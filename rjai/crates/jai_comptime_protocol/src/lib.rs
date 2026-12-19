#![forbid(unsafe_code)]

use std::borrow::Cow;
use std::io;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

mod intercepts;
pub use intercepts::TypecheckedInterest;

mod host_reply;
pub use host_reply::{HostReplyBusy, HostReplySlot};

include!("../generated/compiler_api_enums.rs");

#[cfg(test)]
mod message_tests;
#[cfg(test)]
mod segment_tests;

/// An operation input returned untouched alongside the reason it was refused.
pub struct Refused<I, R> {
    pub input: Box<I>,
    pub reason: Box<R>,
}

impl<I, R> Refused<I, R> {
    pub fn new(input: I, reason: R) -> Self {
        Self {
            input: Box::new(input),
            reason: Box::new(reason),
        }
    }
}

impl<I, R: std::fmt::Debug> std::fmt::Debug for Refused<I, R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Refused")
            .field("reason", &self.reason)
            .finish_non_exhaustive()
    }
}

/// Typed host operation emitted by compile-time execution. The driver handles
/// output; Compiler workspace operations use their owned synchronous service.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HostEffectRequest {
    /// Call a source-declared foreign symbol. The compile-time machine loads
    /// the library and makes the call itself, taking the values from the
    /// terminator's arguments; a provider never performs it.
    CallForeignByName {
        binding: jai_semantic_model::ForeignBindingRequest,
    },
    Output {
        bytes: Vec<u8>,
        error: bool,
    },
    /// Synchronous Compiler service call retained in the same reply cell used
    /// by host effects. The VM carries the typed request; this identity binds
    /// a retained encoded reply to that exact execution operation.
    CompilerWorkspace {
        identity: CompilerWorkspaceIdentity,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CompilerWorkspaceIdentity {
    pub workspace: Option<(u32, u64)>,
    pub store: Option<u64>,
    pub executable: Option<u64>,
    pub source_owner: Option<jai_base::SourceOwnerIdentity<jai_base::UnitId>>,
    pub activation: u64,
    pub operation: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HostEffectResult {
    Output {
        bytes_written: u64,
    },
    CompilerWorkspace {
        identity: CompilerWorkspaceIdentity,
        payload: Vec<u8>,
    },
    /// An original selected message retained in process under its request identity.
    CompilerWorkspaceMessage {
        identity: CompilerWorkspaceIdentity,
        message: Option<Box<CompilerMessageData>>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompilerMessageData {
    pub kind: CompilerMessageKind,
    /// Public `Compilation_Phase` discriminant (`ALL_SOURCE_CODE_PARSED=0` …
    /// `READY_FOR_CUSTOM_LINK_COMMAND=5`). Stamped at emit from the message's
    /// emit-time phase; the VM materializes `Message.phase` from this field
    /// alone — never by parsing `text`.
    pub phase: u32,
    pub workspace: i64,
    pub sequence: u64,
    /// Display / generic string payload (path, diagnostic, phase name, …).
    /// Not a source of truth for the typed `phase` field.
    pub text: Vec<u8>,
    pub location: Option<CompilerMessageLocationData>,
    pub payload: CompilerMessagePayload,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompilerCompletionError {
    None,
    CompilationFailed,
}

/// Location of a procedure header in a TYPECHECKED compiler message.
///
/// The source range (l0/c0/l1/c1) and enclosing-load path form one record.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TypecheckedProcedureHeaderLocation {
    pub fully_pathed_filename: Vec<u8>,
    pub l0: i64,
    pub c0: i64,
    pub l1: i64,
    pub c1: i64,
}

/// The source graph carried with a TYPECHECKED message. Procedure headers and
/// `all` node ids name the primary graph; `references` contains every other
/// owner/version reached by an owned CodeNode reference.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TypecheckedCodeTreeData {
    /// Semantic identity of the producer-side primary tree. The VM remaps it
    /// and its references when publishing this image.
    pub owner: u64,
    pub version: u64,
    pub source: Vec<u8>,
    /// The graph-owned source identity, encoded once for all header roots.
    pub source_name: Vec<u8>,
    pub root: u32,
    pub nodes: Vec<TypecheckedCodeNodeData>,
    pub capture_origin: Option<jai_codetree::CodeCaptureOrigin>,
    pub references: Vec<TypecheckedCodeTreeReferenceData>,
    /// Actual source selected by `from_graph`, retained only in process.
    source_backing: Option<jai_codetree::GraphPresentationBacking>,
}

/// Wire envelope for the complete TYPECHECKED graph and its shared source table.
#[derive(Serialize, Deserialize)]
struct TypecheckedCodeTreeWire {
    owner: u64,
    version: u64,
    graph_buffer: usize,
    root: u32,
    nodes: Vec<TypecheckedCodeNodeData>,
    capture_origin: Option<jai_codetree::CodeCaptureOrigin>,
    references: Vec<TypecheckedCodeTreeReferenceWire>,
    sources: Vec<jai_codetree::PresentationSourceRef>,
    presentation: jai_codetree::PresentationTransfer,
}

#[derive(Serialize, Deserialize)]
struct TypecheckedCodeTreeReferenceWire {
    owner: u64,
    version: u64,
    graph_buffer: usize,
    root: u32,
    nodes: Vec<TypecheckedCodeNodeData>,
    classification: jai_codetree::CodeClassification,
    capture_scope: Option<jai_codetree::ScopeRef>,
    capture_origin: Option<jai_codetree::CodeCaptureOrigin>,
    root_type: Option<jai_codetree::TypeFingerprint>,
}

impl Serialize for TypecheckedCodeTreeData {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut builder = jai_codetree::PresentationTransferBuilder::default();
        let graph_buffer = builder
            .graph_buffer(
                &self.source,
                Some(&self.source_name),
                self.source_backing
                    .as_ref()
                    .and_then(jai_codetree::GraphPresentationBacking::issued),
                self.source_backing
                    .as_ref()
                    .and_then(jai_codetree::GraphPresentationBacking::transferred),
            )
            .map_err(serde::ser::Error::custom)?;
        let reference_buffers = self
            .references
            .iter()
            .map(|tree| {
                builder.graph_buffer(
                    &tree.source,
                    tree.source_name.as_deref(),
                    tree.source_backing
                        .as_ref()
                        .and_then(jai_codetree::GraphPresentationBacking::issued),
                    tree.source_backing
                        .as_ref()
                        .and_then(jai_codetree::GraphPresentationBacking::transferred),
                )
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(serde::ser::Error::custom)?;
        let mut nodes = self.nodes.clone();
        let mut references = self
            .references
            .iter()
            .zip(reference_buffers)
            .map(|(tree, graph_buffer)| TypecheckedCodeTreeReferenceWire {
                owner: tree.owner,
                version: tree.version,
                graph_buffer,
                root: tree.root,
                nodes: tree.nodes.clone(),
                classification: tree.classification,
                capture_scope: tree.capture_scope,
                capture_origin: tree.capture_origin,
                root_type: tree.root_type,
            })
            .collect::<Vec<_>>();
        let sources = nodes
            .iter_mut()
            .chain(references.iter_mut().flat_map(|tree| tree.nodes.iter_mut()))
            .map(|node| {
                let source = builder
                    .project(&node.source)
                    .map_err(serde::ser::Error::custom)?;
                node.source = jai_codetree::CodeSyntaxSource::Unbound;
                Ok(source)
            })
            .collect::<Result<Vec<_>, S::Error>>()?;
        TypecheckedCodeTreeWire {
            owner: self.owner,
            version: self.version,
            graph_buffer,
            root: self.root,
            nodes,
            capture_origin: self.capture_origin,
            references,
            sources,
            presentation: builder.finish(),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for TypecheckedCodeTreeData {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut wire = TypecheckedCodeTreeWire::deserialize(deserializer)?;
        let count = wire
            .references
            .iter()
            .try_fold(wire.nodes.len(), |count, tree| {
                count.checked_add(tree.nodes.len())
            })
            .ok_or_else(|| serde::de::Error::custom("TYPECHECKED node count overflow"))?;
        if wire.sources.len() != count {
            return Err(serde::de::Error::custom(
                "TYPECHECKED presentation source count differs from nodes",
            ));
        }
        let reader = wire
            .presentation
            .resolve()
            .map_err(serde::de::Error::custom)?;
        let (source, source_name) = reader
            .graph_buffer(wire.graph_buffer)
            .map_err(serde::de::Error::custom)?;
        let source = source.to_vec();
        let source_name = source_name
            .ok_or_else(|| serde::de::Error::custom("TYPECHECKED graph lacks a source filename"))?
            .to_vec();
        let source_backing = Some(jai_codetree::GraphPresentationBacking::Transferred(
            reader
                .shared_buffer(wire.graph_buffer)
                .map_err(serde::de::Error::custom)?,
        ));
        for (node, source) in wire
            .nodes
            .iter_mut()
            .chain(
                wire.references
                    .iter_mut()
                    .flat_map(|tree| tree.nodes.iter_mut()),
            )
            .zip(wire.sources)
        {
            if !matches!(node.source, jai_codetree::CodeSyntaxSource::Unbound) {
                return Err(serde::de::Error::custom(
                    "TYPECHECKED node carries a duplicate presentation source",
                ));
            }
            node.source = reader.source(source).map_err(serde::de::Error::custom)?;
        }
        let references = wire
            .references
            .into_iter()
            .map(|tree| {
                let (source, source_name) = reader
                    .graph_buffer(tree.graph_buffer)
                    .map_err(serde::de::Error::custom)?;
                Ok(TypecheckedCodeTreeReferenceData {
                    owner: tree.owner,
                    version: tree.version,
                    source: source.to_vec(),
                    source_name: source_name.map(<[u8]>::to_vec),
                    root: tree.root,
                    nodes: tree.nodes,
                    classification: tree.classification,
                    capture_scope: tree.capture_scope,
                    capture_origin: tree.capture_origin,
                    root_type: tree.root_type,
                    source_backing: Some(jai_codetree::GraphPresentationBacking::Transferred(
                        reader
                            .shared_buffer(tree.graph_buffer)
                            .map_err(serde::de::Error::custom)?,
                    )),
                })
            })
            .collect::<Result<Vec<_>, D::Error>>()?;
        Ok(Self {
            owner: wire.owner,
            version: wire.version,
            source,
            source_name,
            root: wire.root,
            nodes: wire.nodes,
            capture_origin: wire.capture_origin,
            references,
            source_backing,
        })
    }
}

/// One CodeTree in the owned-reference closure of the primary source graph.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypecheckedCodeTreeReferenceData {
    pub owner: u64,
    pub version: u64,
    pub source: Vec<u8>,
    pub source_name: Option<Vec<u8>>,
    pub root: u32,
    pub nodes: Vec<TypecheckedCodeNodeData>,
    pub classification: jai_codetree::CodeClassification,
    pub capture_scope: Option<jai_codetree::ScopeRef>,
    pub capture_origin: Option<jai_codetree::CodeCaptureOrigin>,
    pub root_type: Option<jai_codetree::TypeFingerprint>,
    source_backing: Option<jai_codetree::GraphPresentationBacking>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TypecheckedCodeNodeData {
    pub id: u32,
    pub kind: u8,
    pub kind_detail: Option<jai_codetree::CodeNodeKind>,
    /// Node-owned syntax backing; decoding bytes never mints a lexical pin.
    pub source: jai_codetree::CodeSyntaxSource,
    pub presentation: jai_codetree::CodePresentation,
    pub flags: jai_codetree::CodeNodeFlags,
    pub text: Option<Vec<u8>>,
    pub literal: Option<jai_codetree::CodeLiteralValue>,
    pub child_edges: Vec<jai_codetree::CodeNodeChild>,
    pub enclosing_load: Option<jai_codetree::CodeNodeReference>,
    pub type_info_id: Option<jai_base::TypeInfoId>,
    pub metadata: jai_codetree::CodeNodeData,
    /// Owner-qualified anchors survive the worker boundary; HIR-local ids do not.
    pub semantic_provider_declaration: Option<jai_codetree::CodeProviderDeclaration>,
    pub semantic_type_provider_anchors: Vec<jai_codetree::CodeProviderTypeAnchor>,
    pub procedure_call: Option<jai_codetree::CodeProcedureCallMetadata>,
    pub procedure_flags: u64,
    pub procedure_argument_count: u32,
    pub operator_type: Option<u32>,
}

impl TypecheckedCodeTreeData {
    /// Describe an authenticated published closure, retaining each node's exact
    /// private source pin for in-process recapture. Serialized descriptions
    /// retain backing bytes without recreating those issuer capabilities.
    pub fn from_graph(graph: &jai_codetree::CodeGraphImage) -> Result<Self, String> {
        fn bind_sources(
            nodes: &mut [TypecheckedCodeNodeData],
            pin: &jai_codetree::PublishedCodeTree,
        ) -> Result<(), String> {
            for node in nodes {
                node.source = pin
                    .syntax_source(jai_codetree::CodeNodeId(node.id))
                    .map_err(|error| format!("invalid TYPECHECKED node source: {error}"))?;
            }
            Ok(())
        }
        let primary = graph.primary();
        let mut data = Self::from_code_tree(primary.tree())?;
        data.owner = primary.owner().0;
        data.source_backing = Some(jai_codetree::GraphPresentationBacking::Issued(
            primary.clone(),
        ));
        bind_sources(&mut data.nodes, primary)?;
        data.references = graph
            .pins_in_source_order()
            .into_iter()
            .filter(|pin| !pin.same_revision(primary))
            .map(|pin| {
                let tree = pin.tree();
                let mut nodes = Self::encode_nodes(tree);
                bind_sources(&mut nodes, pin)?;
                Ok(TypecheckedCodeTreeReferenceData {
                    owner: pin.owner().0,
                    version: pin.version().0,
                    source: tree.source.to_vec(),
                    source_name: tree.source_name.clone(),
                    root: tree.root.0,
                    nodes,
                    classification: tree.classification,
                    capture_scope: tree.capture_scope,
                    capture_origin: tree.capture_origin,
                    root_type: tree.root_type,
                    source_backing: Some(jai_codetree::GraphPresentationBacking::Issued(
                        pin.clone(),
                    )),
                })
            })
            .collect::<Result<_, String>>()?;
        Ok(data)
    }

    fn kind_data(kind: &jai_codetree::CodeNodeKind) -> (u8, Option<jai_codetree::CodeNodeKind>) {
        let tag = kind.jai_code_node_kind_tag();
        let detail = (tag.into_code_node_kind().as_ref() != Some(kind)).then(|| kind.clone());
        (tag.value(), detail)
    }

    fn decode_kind(
        tag: u8,
        detail: Option<jai_codetree::CodeNodeKind>,
        node: u32,
    ) -> Result<jai_codetree::CodeNodeKind, String> {
        let tag_kind = jai_codetree::JaiCodeNodeKindTag::from_value(tag)
            .ok_or_else(|| format!("unknown TYPECHECKED CodeTree node kind {tag}"))?;
        match detail {
            Some(detail) if detail.jai_code_node_kind_value() == tag => Ok(detail),
            Some(_) => Err(format!(
                "TYPECHECKED CodeTree node {node} has invalid kind metadata"
            )),
            None => tag_kind.into_code_node_kind().ok_or_else(|| {
                format!("TYPECHECKED CodeTree node {node} is missing kind metadata")
            }),
        }
    }

    fn encode_nodes(tree: &jai_codetree::CodeTree) -> Vec<TypecheckedCodeNodeData> {
        tree.nodes
            .iter()
            .map(|node| {
                let (kind, kind_detail) = Self::kind_data(&node.kind);
                TypecheckedCodeNodeData {
                    id: node.id.0,
                    kind,
                    kind_detail,
                    source: node.source.clone(),
                    presentation: node.presentation.clone(),
                    flags: node.flags,
                    text: node.text.as_ref().map(|text| text.as_bytes().to_vec()),
                    literal: node.literal.clone(),
                    child_edges: node.child_edges.clone(),
                    enclosing_load: node.enclosing_load,
                    type_info_id: node.type_info_id,
                    metadata: node.metadata.clone(),
                    semantic_provider_declaration: node.semantic_provider_declaration,
                    semantic_type_provider_anchors: node.semantic_type_provider_anchors.clone(),
                    procedure_call: node.procedure_call.clone(),
                    procedure_flags: node.procedure_flags.bits(),
                    procedure_argument_count: node.procedure_argument_count,
                    operator_type: node.operator_type,
                }
            })
            .collect()
    }

    /// Encode one graph and the transitive CodeTrees its owned node references
    /// name. References retain their producer identities until the VM publishes
    /// the whole closure into its own store.
    #[cfg(test)]
    fn from_code_tree_references<'a>(
        owner: jai_codetree::CodeTreeOwnerId,
        tree: &jai_codetree::CodeTree,
        references: impl IntoIterator<
            Item = (jai_codetree::CodeTreeOwnerId, &'a jai_codetree::CodeTree),
        >,
    ) -> Result<Self, String> {
        let mut data = Self::from_code_tree(tree)?;
        data.owner = owner.0;
        data.version = tree.version.0;
        data.references = references
            .into_iter()
            .map(|(owner, tree)| {
                tree.validate()
                    .map_err(|error| format!("invalid referenced CodeTree: {error}"))?;
                Ok(TypecheckedCodeTreeReferenceData {
                    owner: owner.0,
                    version: tree.version.0,
                    source: tree.source.to_vec(),
                    source_name: tree.source_name.clone(),
                    root: tree.root.0,
                    nodes: Self::encode_nodes(tree),
                    classification: tree.classification,
                    capture_scope: tree.capture_scope,
                    capture_origin: tree.capture_origin,
                    root_type: tree.root_type,
                    source_backing: tree.presentation_buffer.clone(),
                })
            })
            .collect::<Result<Vec<_>, String>>()?;
        Ok(data)
    }

    /// Validate the source-backed graph shape before it is projected into a
    /// TYPECHECKED message. Header metadata is checked by the engine, where
    /// both representations are available; this owns only graph invariants
    /// and whether [`TypecheckedCodeNodeData`] can represent each node.
    pub fn validate_typechecked_code_tree(tree: &jai_codetree::CodeTree) -> Result<(), String> {
        tree.validate()
            .map_err(|error| format!("invalid TYPECHECKED CodeTree: {error}"))?;
        if tree.classification != jai_codetree::CodeClassification::Block {
            return Err("TYPECHECKED CodeTree must have Block classification".to_owned());
        }
        if tree
            .source_name
            .as_deref()
            .filter(|name| !name.is_empty())
            .is_none()
        {
            return Err("TYPECHECKED CodeTree is missing its exact source filename".to_owned());
        }
        let root = tree
            .nodes
            .get(tree.root.0 as usize)
            .ok_or_else(|| format!("TYPECHECKED CodeTree root {} is missing", tree.root.0))?;
        if root.kind != jai_codetree::CodeNodeKind::Block {
            return Err(format!(
                "TYPECHECKED CodeTree root {} is {}, not BLOCK",
                tree.root.0,
                root.kind.jai_code_node_kind_name()
            ));
        }
        for node in &tree.nodes {
            let (kind, kind_detail) = Self::kind_data(&node.kind);
            Self::decode_kind(kind, kind_detail, node.id.0)?;
        }
        Ok(())
    }

    fn from_code_tree(tree: &jai_codetree::CodeTree) -> Result<Self, String> {
        Self::validate_typechecked_code_tree(tree)?;
        let source_name = tree
            .source_name
            .clone()
            .filter(|name| !name.is_empty())
            .ok_or_else(|| {
                "TYPECHECKED CodeTree is missing its exact source filename".to_owned()
            })?;
        Ok(Self {
            owner: 0,
            version: tree.version.0,
            source: tree.source.to_vec(),
            source_name,
            root: tree.root.0,
            nodes: Self::encode_nodes(tree),
            capture_origin: tree.capture_origin,
            references: Vec::new(),
            source_backing: tree.presentation_buffer.clone(),
        })
    }

    pub fn into_code_trees(
        self,
    ) -> Result<Vec<(u64, jai_codetree::CodeTreeVersion, jai_codetree::CodeTree)>, String> {
        let TypecheckedCodeTreeData {
            owner,
            version,
            source,
            source_name,
            root,
            nodes,
            capture_origin,
            references,
            source_backing,
        } = self;
        if source_name.is_empty() {
            return Err("TYPECHECKED CodeTree is missing its exact source filename".to_owned());
        }
        let primary = decode_typechecked_code_tree(
            source,
            Some(source_name),
            source_backing,
            root,
            nodes,
            jai_codetree::CodeClassification::Block,
            None,
            capture_origin,
            None,
            jai_codetree::CodeTreeVersion(version),
        )?;
        Self::validate_typechecked_code_tree(&primary)?;
        let mut graphs = vec![(owner, primary.version, primary)];
        for reference in references {
            graphs.push(reference.into_code_tree()?);
        }
        Ok(graphs)
    }
}

impl TypecheckedCodeTreeReferenceData {
    fn into_code_tree(
        self,
    ) -> Result<(u64, jai_codetree::CodeTreeVersion, jai_codetree::CodeTree), String> {
        let version = jai_codetree::CodeTreeVersion(self.version);
        let tree = decode_typechecked_code_tree(
            self.source,
            self.source_name,
            self.source_backing,
            self.root,
            self.nodes,
            self.classification,
            self.capture_scope,
            self.capture_origin,
            self.root_type,
            version,
        )?;
        Ok((self.owner, version, tree))
    }
}

fn decode_typechecked_code_tree(
    source: Vec<u8>,
    source_name: Option<Vec<u8>>,
    presentation_buffer: Option<jai_codetree::GraphPresentationBacking>,
    root: u32,
    nodes: Vec<TypecheckedCodeNodeData>,
    classification: jai_codetree::CodeClassification,
    capture_scope: Option<jai_codetree::ScopeRef>,
    capture_origin: Option<jai_codetree::CodeCaptureOrigin>,
    root_type: Option<jai_codetree::TypeFingerprint>,
    version: jai_codetree::CodeTreeVersion,
) -> Result<jai_codetree::CodeTree, String> {
    let nodes = nodes
        .into_iter()
        .map(|node| {
            let kind = TypecheckedCodeTreeData::decode_kind(node.kind, node.kind_detail, node.id)?;
            Ok(jai_codetree::CodeNode {
                id: jai_codetree::CodeNodeId(node.id),
                kind,
                flags: node.flags,
                source: node.source,
                lookup_scope: None,
                presentation: node.presentation,
                text: node
                    .text
                    .map(|text| {
                        String::from_utf8(text)
                            .map_err(|_| "TYPECHECKED CodeTree text is not UTF-8".to_owned())
                    })
                    .transpose()?,
                literal: node.literal,
                child_edges: node.child_edges,
                enclosing_load: node.enclosing_load,
                operator_type: node.operator_type,
                type_info_id: node.type_info_id,
                metadata: node.metadata,
                semantic_declaration_id: None,
                semantic_type_syntax_range: None,
                semantic_provider_declaration: node.semantic_provider_declaration,
                semantic_type_provider_anchors: node.semantic_type_provider_anchors,
                procedure_call: node.procedure_call,
                procedure_flags: jai_codetree::CodeProcedureFlags::from_bits_retain(
                    node.procedure_flags,
                ),
                procedure_argument_count: node.procedure_argument_count,
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    let tree = jai_codetree::CodeTree {
        root: jai_codetree::CodeNodeId(root),
        nodes,
        source: presentation_buffer
            .as_ref()
            .and_then(|backing| {
                backing
                    .transferred()
                    .map(|buffer| &buffer.bytes)
                    .or_else(|| backing.issued().map(|tree| &tree.source))
                    .filter(|text| text.as_slice() == source.as_slice())
            })
            .cloned()
            .unwrap_or_else(|| source.into()),
        presentation_buffer,
        source_name,
        capture_scope,
        capture_origin,
        semantic_expression_ids: std::collections::BTreeMap::new(),
        semantic_hir_owner: None,
        descriptor_capture: None,
        capture_bindings: Default::default(),
        expression_node_ids: Vec::new(),
        flat_occurrences: Default::default(),
        classification,
        root_type,
        schema_version: jai_codetree::CODE_SCHEMA_VERSION,
        version,
    };
    tree.validate()
        .map_err(|error| format!("invalid TYPECHECKED CodeTree: {error}"))?;
    Ok(tree)
}

/// Structured procedure header in a TYPECHECKED compiler message.
///
/// `type_info_id` is a typed reference to the existing Type_Info image, not a
/// second encoding of Type_Info bytes. Absent means the producer did not stamp
/// a type. `argument_count` and
/// `notes` are the source header's parameter and `Code_Note.text` projections.
/// `foreign_library` is empty if no library was named; `foreign_symbol` is
/// empty for non-foreign declarations and otherwise carries the effective
/// symbol name, including the declaration-name default.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TypecheckedProcedureHeaderData {
    pub name: Vec<u8>,
    pub procedure_flags: u64,
    pub type_info_id: Option<jai_base::TypeInfoId>,
    pub location: Option<TypecheckedProcedureHeaderLocation>,
    pub argument_count: usize,
    pub notes: Vec<Vec<u8>>,
    pub code_root: Option<u32>,
    pub foreign_library: Vec<u8>,
    pub foreign_symbol: Vec<u8>,
}

/// Structured TYPECHECKED entry for `declarations`, `procedure_bodies`, and
/// `structs` in a compiler message.
///
/// Same Type_Info image reference contract as procedure headers: `type_info_id`
/// points at the published image; `None` represents a name-only entry.
///
/// `notes` are `Code_Note.text` values; empty is
/// honest absence — never invent a note from the entry name.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TypecheckedCodeEntryData {
    pub name: Vec<u8>,
    pub type_info_id: Option<jai_base::TypeInfoId>,
    pub location: Option<TypecheckedProcedureHeaderLocation>,
    pub notes: Vec<Vec<u8>>,
    pub code_root: Option<u32>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompilerMessagePayload {
    pub module_name: Vec<u8>,
    pub module_type: Option<CompilerModuleType>,
    pub enclosing_import: Option<Box<CompilerMessageData>>,
    pub from_a_string: bool,
    pub fully_pathed_filename: Vec<u8>,
    pub source_identity: Vec<u8>,
    pub resolved_identity: Vec<u8>,
    pub requested_name: Vec<u8>,
    pub diagnostic_code: Vec<u8>,
    pub declarations: Vec<TypecheckedCodeEntryData>,
    /// Node ids in the parser-backed source tree's preorder. The graph can
    /// also contain source-less header records outside this list.
    pub all: Vec<u32>,
    pub procedure_headers: Vec<TypecheckedProcedureHeaderData>,
    pub code_tree: Option<TypecheckedCodeTreeData>,
    pub procedure_bodies: Vec<TypecheckedCodeEntryData>,
    pub structs: Vec<TypecheckedCodeEntryData>,
    /// The link step's fields keep `Message_Phase`'s names.
    pub executable_name: Vec<u8>,
    pub executable_write_failed: bool,
    pub linker_exit_code: Option<i32>,
    pub compiler_generated_object_files: Vec<Vec<u8>>,
    pub support_object_files: Vec<Vec<u8>>,
    /// Ordered linker library names, encoded verbatim as UTF-8 bytes. These
    /// are not resolved file paths; preserve duplicates and exact-name syntax.
    pub system_libraries: Vec<Vec<u8>>,
    pub user_libraries: Vec<Vec<u8>>,
    /// `Message_Complete.error_code`.
    pub error_code: Option<CompilerCompletionError>,
}

impl CompilerMessagePayload {
    /// Project the link plan's library names into `Message_Phase.system_libraries`.
    /// No driver flags, file suffixes, or search policy are applied here.
    pub fn set_system_libraries(&mut self, names: impl IntoIterator<Item = impl Into<String>>) {
        self.system_libraries = names
            .into_iter()
            .map(|name| name.into().into_bytes())
            .collect();
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompilerMessageLocationData {
    pub fully_pathed_filename: Vec<u8>,
    pub line_number: i64,
    pub character_number: i64,
}

pub type HostEffectReply = Result<HostEffectResult, EffectError>;

/// A host operation's completion, including an unwind after admission began.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HostCompletion {
    Returned(HostEffectReply),
    Unwound,
}

/// A failed host effect. Cloning an I/O failure for the effect log or a
/// retained reply keeps the original error and its payload alive.
/// Two I/O failures compare equal only for the same operation and occurrence.
#[derive(Clone, Debug)]
pub enum EffectError {
    Denied {
        operation: Cow<'static, str>,
    },
    Io {
        operation: Cow<'static, str>,
        source: Arc<io::Error>,
    },
    /// A reported failure without a single underlying I/O error.
    Failed {
        operation: Cow<'static, str>,
        message: String,
    },
    Unsupported {
        operation: Cow<'static, str>,
    },
}

impl EffectError {
    /// Retain the error itself, including its OS code or custom payload.
    pub fn io(operation: impl Into<Cow<'static, str>>, source: io::Error) -> Self {
        Self::Io {
            operation: operation.into(),
            source: Arc::new(source),
        }
    }
}

impl std::fmt::Display for EffectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Denied { operation } => write!(f, "{operation} is not permitted"),
            Self::Io { operation, source } => write!(f, "{operation} failed: {source}"),
            Self::Failed { operation, message } => write!(f, "{operation} failed: {message}"),
            Self::Unsupported { operation } => write!(f, "{operation} is not supported"),
        }
    }
}

impl std::error::Error for EffectError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source.as_ref()),
            _ => None,
        }
    }
}

impl PartialEq for EffectError {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Denied { operation: left }, Self::Denied { operation: right })
            | (Self::Unsupported { operation: left }, Self::Unsupported { operation: right }) => {
                left == right
            },
            (
                Self::Io { operation, source },
                Self::Io {
                    operation: other_operation,
                    source: other_source,
                },
            ) => operation == other_operation && Arc::ptr_eq(source, other_source),
            (
                Self::Failed { operation, message },
                Self::Failed {
                    operation: other_operation,
                    message: other_message,
                },
            ) => operation == other_operation && message == other_message,
            _ => false,
        }
    }
}

impl Eq for EffectError {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EffectRecord {
    pub request: HostEffectRequest,
    pub result: Result<HostEffectResult, EffectError>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EffectLog {
    records: Vec<EffectRecord>,
}

impl EffectLog {
    pub fn records(&self) -> &[EffectRecord] {
        &self.records
    }

    pub fn push(&mut self, record: EffectRecord) {
        self.records.push(record);
    }
}

pub trait EffectProvider {
    fn perform(
        &mut self,
        request: HostEffectRequest,
        effect_began: &mut dyn FnMut(),
    ) -> Result<HostEffectResult, EffectError>;
    fn log(&self) -> &EffectLog;
    /// Cancel the active operation. Synchronous providers may keep the
    /// default implementation.
    fn cancel(&mut self) {}
    /// End the provider session and release every resource still owned by it.
    /// Repeated shutdown must not repeat effects or lose a previous failure.
    /// Providers with no session-owned resources may keep the default implementation.
    fn shutdown(&mut self) -> Result<(), EffectError> {
        Ok(())
    }
}

#[cfg(test)]
mod capture_origin_tests {
    use jai_base::{FileId, SourceRevision, UnitId, UnitInstanceFingerprint};
    use jai_codetree::test_fixtures::captured_code_in_scope;
    use jai_codetree::{
        CodeCaptureId, CodeCaptureOrigin, CodeNodeFlags, CodeSemanticOwner, CodeTree,
        CodeTreeOwnerId, ScopeRef,
    };

    use super::*;

    fn flat_source_tree(
        unit: UnitId,
        file: FileId,
        source: std::sync::Arc<[u8]>,
        name: &[u8],
    ) -> CodeTree {
        let parsed = std::sync::Arc::new(jai_parse::parse_full_owned(file, source));
        jai_codetree::project_source_code(unit, &parsed, name)
            .unwrap()
            .expect("full-file Code projection")
    }

    #[test]
    fn typechecked_graph_transfer_shares_source_bytes_and_keeps_reference_cycles() {
        fn encoded(count: usize) -> (Vec<u8>, Vec<u8>) {
            let marker = b"UNIQUE_TRANSFER_SOURCE_MARKER_6b7c8d9e";
            let mut source = format!("// {}\n", std::str::from_utf8(marker).unwrap());
            for i in 0..count {
                source.push_str(&format!("item_{i} :: {i};\n"));
            }
            let source: std::sync::Arc<[u8]> = source.into_bytes().into();
            let mut first = flat_source_tree(
                UnitId(71),
                FileId(71),
                source.clone(),
                b"/project/first.jai",
            );
            let mut second = flat_source_tree(
                UnitId(72),
                FileId(72),
                source.clone(),
                b"/project/second.jai",
            );
            let mut store = jai_codetree::CodeTreeStore::new();
            let owner = store.owner();
            let reservation = store.reserve_versions(2).unwrap();
            let [first_version, second_version] = reservation.versions().try_into().unwrap();
            first.version = first_version;
            second.version = second_version;
            first.nodes[first.root.0 as usize].enclosing_load =
                Some(jai_codetree::CodeNodeReference::Owned {
                    owner,
                    handle: jai_codetree::CodeNodeHandle {
                        version: second_version,
                        node: second.root,
                    },
                });
            second.nodes[second.root.0 as usize].enclosing_load =
                Some(jai_codetree::CodeNodeReference::Owned {
                    owner,
                    handle: jai_codetree::CodeNodeHandle {
                        version: first_version,
                        node: first.root,
                    },
                });
            let pins = store
                .publish_group(reservation, vec![first, second])
                .unwrap();
            let graph = jai_codetree::CodeGraphImage::close(pins[0].clone(), |owner, version| {
                (owner == store.owner())
                    .then(|| store.published(version))
                    .flatten()
            })
            .unwrap();
            let data = TypecheckedCodeTreeData::from_graph(&graph).unwrap();
            let bytes = postcard::to_allocvec(&data).unwrap();
            let mut later = pins[0].tree().clone();
            for node in &mut later.nodes {
                node.source = pins[0].syntax_source(node.id).unwrap();
            }
            later.nodes[later.root.0 as usize].enclosing_load =
                Some(jai_codetree::CodeNodeReference::Owned {
                    owner,
                    handle: jai_codetree::CodeNodeHandle {
                        version: first_version,
                        node: pins[0].root,
                    },
                });
            let later = store.publish(later).unwrap();
            let later_graph = jai_codetree::CodeGraphImage::close(later, |owner, version| {
                (owner == store.owner())
                    .then(|| store.published(version))
                    .flatten()
            })
            .unwrap();
            let later_bytes =
                postcard::to_allocvec(&TypecheckedCodeTreeData::from_graph(&later_graph).unwrap())
                    .unwrap();
            assert_eq!(
                later_bytes
                    .windows(marker.len())
                    .filter(|window| *window == marker.as_slice())
                    .count(),
                3,
                "a later revision retains its own buffer and shares the earlier pin"
            );
            let mut renamed = data.clone();
            renamed.source_name = b"/project/renamed.jai".to_vec();
            let renamed_bytes = postcard::to_allocvec(&renamed).unwrap();
            assert_eq!(
                renamed_bytes
                    .windows(marker.len())
                    .filter(|window| *window == marker.as_slice())
                    .count(),
                3,
                "a changed graph source name cannot reuse the original pin's backing"
            );
            let decoded: TypecheckedCodeTreeData = postcard::from_bytes(&bytes).unwrap();
            let reencoded = postcard::to_allocvec(&decoded).unwrap();
            assert_eq!(
                reencoded
                    .windows(marker.len())
                    .filter(|window| *window == marker.as_slice())
                    .count(),
                2,
                "decoded graph and origins keep the same shared backings"
            );
            let trees = decoded.into_code_trees().unwrap();
            assert_eq!(trees.len(), 2);
            let mut matching = trees[0].2.clone();
            let root = matching.root;
            let first = matching.nodes[root.0 as usize].child_edges.remove(0).node;
            let location = matching.nodes[first.0 as usize]
                .source
                .location()
                .unwrap()
                .clone();
            matching.nodes[first.0 as usize].source =
                jai_codetree::CodeSyntaxSource::TransferredLocal(location);
            let mut changed = matching.clone();
            changed.source_name = Some(b"/project/changed.jai".to_vec());
            matching.add_block_member(root, first).unwrap();
            changed.add_block_member(root, first).unwrap();
            assert_eq!(matching.nodes[root.0 as usize].child_edges[0].node, first);
            assert_eq!(
                changed.nodes[root.0 as usize]
                    .child_edges
                    .last()
                    .unwrap()
                    .node,
                first
            );
            for (_, _, tree) in &trees {
                assert_eq!(tree.source.as_slice(), source.as_ref());
                assert!(tree.nodes[tree.root.0 as usize].enclosing_load.is_some());
                assert!(tree.lexical_origin(tree.root).is_none());
            }
            (bytes, marker.to_vec())
        }
        let (small, marker) = encoded(16);
        let (large, _) = encoded(32);
        for bytes in [&small, &large] {
            assert_eq!(
                bytes
                    .windows(marker.len())
                    .filter(|window| *window == marker.as_slice())
                    .count(),
                2,
                "the two independent equal graph backings appear once each"
            );
        }
        assert!(
            large.len() < small.len() * 3,
            "doubling graph size must not quadruple its wire bytes"
        );
    }

    #[test]
    fn transferred_run_syntax_preserves_mode_and_rejects_conflicting_flags() {
        use jai_codetree::{CodeDirectiveRunFlags, CodeRunMode, CodeRunSyntax};

        #[derive(serde::Serialize)]
        struct WireRun {
            flags: u32,
            mode: CodeRunMode,
            assertion_string: Vec<u8>,
        }
        let wire = WireRun {
            flags: 0x8000_0000,
            mode: CodeRunMode::Host,
            assertion_string: Vec::new(),
        };
        let source = CodeRunSyntax::new(
            wire.mode,
            CodeDirectiveRunFlags::from_bits_retain(wire.flags),
            Vec::new(),
        );
        let bytes = postcard::to_allocvec(&source).unwrap();
        assert_eq!(bytes, postcard::to_allocvec(&wire).unwrap());
        let decoded: CodeRunSyntax = postcard::from_bytes(&bytes).unwrap();
        assert_eq!(decoded.mode(), wire.mode);
        assert_eq!(decoded.flags().bits(), wire.flags);

        let invalid = WireRun {
            flags: wire.flags | CodeDirectiveRunFlags::STALLABLE.bits(),
            ..wire
        };
        let bytes = postcard::to_allocvec(&invalid).unwrap();
        assert!(
            postcard::from_bytes::<CodeRunSyntax>(&bytes).is_err(),
            "the wire cannot supply two conflicting execution modes"
        );
    }

    #[test]
    fn typechecked_nodes_preserve_private_template_source_ownership() {
        let owner =
            jai_base::TemplateSourceOwnerIssuer.issue(jai_base::UnitFingerprint([0x67; 32]));
        let source_owner = jai_base::SourceOwnerIdentity::Template(owner);
        let tree = jai_codetree::procedure_header_graph(
            source_owner,
            FileId(67),
            b"",
            Some(b"/project/template.jai"),
        );
        let encoded = TypecheckedCodeTreeData::from_code_tree(&tree).unwrap();
        assert_eq!(
            encoded.nodes[0].source.location().unwrap().owner,
            source_owner
        );
        let decoded = encoded.into_code_trees().unwrap();
        assert_eq!(decoded.len(), 1);
        let source = decoded[0].2.nodes[0].source.location().unwrap();
        assert_eq!(source.owner, source_owner);
        assert_eq!(source.owner.instance(), None);
    }

    #[test]
    fn full_source_type_occurrence_survives_only_with_the_issuing_holder() {
        use std::sync::Arc;
        let source: Arc<[u8]> = b"value: #type,distinct T;".as_slice().into();
        let parsed = Arc::new(jai_parse::parse_full_owned(FileId(94), Arc::clone(&source)));
        let mut tree = jai_codetree::project_source_code(UnitId(94), &parsed, b"/project/type.jai")
            .unwrap()
            .expect("full-file flat projection");
        assert_eq!(tree.source.as_ptr(), source.as_ptr());
        assert_eq!(tree.render_bytes(tree.root).unwrap(), source.as_ref());
        let declaration = tree
            .node(tree.root)
            .unwrap()
            .child(jai_codetree::CodeChildRole::BlockMember(0))
            .unwrap();
        let ty = tree
            .node(declaration)
            .unwrap()
            .child(jai_codetree::CodeChildRole::DeclarationType)
            .unwrap();
        let node = tree.node(ty).unwrap();
        let actual = tree.authored_occurrence(ty).expect("type-use occurrence");
        assert!(std::ptr::eq(actual.parsed(), parsed.as_ref()));
        let jai_codetree::AuthoredSyntax::Node(node_id) = actual.syntax() else {
            panic!("a type-use parser node")
        };
        assert_eq!(
            actual.parsed().tree.span(node_id),
            node.source.location().unwrap().range
        );
        let jai_parse::NodeView::Directive { token, values } = actual.parsed().tree.node(node_id)
        else {
            panic!("expected authored type directive");
        };
        assert_eq!(
            actual.parsed().tokens.kind(token),
            jai_parse::TokenKind::DirType
        );
        let leaf = tree
            .node(ty)
            .unwrap()
            .child(jai_codetree::CodeChildRole::TypeDirectiveTarget)
            .unwrap();
        let inner = tree.authored_occurrence(leaf).unwrap();
        assert_eq!(
            parsed
                .tree
                .list(values)
                .next_back()
                .map(jai_codetree::AuthoredSyntax::Node),
            Some(inner.syntax())
        );
        assert_ne!(actual, inner);
        // Re-parsing identical bytes must not compare equal to the first product.
        let second = Arc::new(jai_parse::parse_full_owned(FileId(94), Arc::clone(&source)));
        let duplicate =
            jai_codetree::project_source_code(UnitId(94), &second, b"/project/type.jai")
                .unwrap()
                .unwrap();
        assert_ne!(actual, duplicate.authored_occurrence(ty).unwrap());
        let occurrence_id = actual.syntax();
        tree.nodes[ty.0 as usize].presentation = jai_codetree::CodePresentation::Synthesized;
        let pin = jai_codetree::CodeTreeStore::new().publish(tree).unwrap();
        let graph = jai_codetree::CodeGraphImage::close(pin, |_, _| None).unwrap();
        let data = TypecheckedCodeTreeData::from_graph(&graph).unwrap();
        let bytes = postcard::to_allocvec(&data).unwrap();
        let in_process = data.into_code_trees().unwrap();
        let held = in_process[0]
            .2
            .authored_occurrence(ty)
            .expect("retained source pin");
        assert_eq!(held.syntax(), occurrence_id);
        assert!(std::ptr::eq(held.parsed(), parsed.as_ref()));
        let transferred: TypecheckedCodeTreeData = postcard::from_bytes(&bytes).unwrap();
        let trees = transferred.into_code_trees().unwrap();
        let tree = &trees[0].2;
        assert_eq!(tree.source.as_slice(), source.as_ref());
        assert_eq!(tree.render_node(ty).unwrap(), "#type,distinct T");
        assert!(tree.lexical_origin(ty).is_none());
        assert!(tree.authored_occurrence(ty).is_none());
    }

    #[test]
    fn canonical_cast_modes_preserve_the_code_wire_values() {
        use jai_parse::CastMode;
        for (index, mode) in [
            CastMode::Checked,
            CastMode::Unchecked,
            CastMode::Truncate,
            CastMode::Force,
        ]
        .into_iter()
        .enumerate()
        {
            let old_wire = [index as u8];
            assert_eq!(postcard::to_allocvec(&mode).unwrap(), old_wire);
            assert_eq!(postcard::from_bytes::<CastMode>(&old_wire).unwrap(), mode);
        }
        let source =
            b"a :: cast(u8) 1; b :: cast,no_check(u8) 2; c :: xx,trunc 3; d :: cast,force(s32) 4;";
        let tree = flat_source_tree(
            UnitId(94),
            FileId(94),
            source.as_slice().into(),
            b"sample.jai",
        );
        let baseline = TypecheckedCodeTreeData::from_code_tree(&tree).unwrap();
        let wire = postcard::to_allocvec(&baseline).unwrap();
        let decoded: TypecheckedCodeTreeData = postcard::from_bytes(&wire).unwrap();
        let (_, _, detached) = decoded.into_code_trees().unwrap().pop().unwrap();
        assert_eq!(detached.render_bytes(detached.root).unwrap(), source);
        for original in &tree.nodes {
            if matches!(original.metadata, jai_codetree::CodeNodeData::Cast { .. }) {
                assert_eq!(
                    detached.node(original.id).unwrap().metadata,
                    original.metadata
                );
            }
        }
    }

    #[test]
    fn full_file_formal_default_transfers_shape_but_not_its_parser_origin() {
        use jai_codetree::CodeChildRole as Role;
        let source = b"sample :: (items: ..int = .[7, 9]) {}";
        let tree = flat_source_tree(
            UnitId(94),
            FileId(94),
            source.as_slice().into(),
            b"sample.jai",
        );
        let header = tree
            .node(tree.root)
            .unwrap()
            .child(Role::BlockMember(0))
            .unwrap();
        let formal = tree
            .node(header)
            .unwrap()
            .child(Role::ProcedureParameter(0))
            .unwrap();
        let default = tree
            .node(formal)
            .unwrap()
            .child(Role::DeclarationExpression)
            .unwrap();
        let item = tree
            .node(default)
            .unwrap()
            .child(Role::ArrayLiteralMember(1))
            .unwrap();
        assert!(tree.authored_occurrence(formal).is_some());
        assert!(tree.authored_occurrence(item).is_some());
        let pin = jai_codetree::CodeTreeStore::new().publish(tree).unwrap();
        let graph = jai_codetree::CodeGraphImage::close(pin, |_, _| None).unwrap();
        let data = TypecheckedCodeTreeData::from_graph(&graph).unwrap();
        let bytes = postcard::to_allocvec(&data).unwrap();
        let transferred: TypecheckedCodeTreeData = postcard::from_bytes(&bytes).unwrap();
        let (_, _, tree) = transferred.into_code_trees().unwrap().pop().unwrap();
        assert_eq!(tree.render_bytes(tree.root).unwrap(), source);
        assert_eq!(tree.render_bytes(default).unwrap(), b".[7, 9]");
        assert_eq!(
            tree.node(default)
                .unwrap()
                .child(Role::ArrayLiteralMember(1)),
            Some(item)
        );
        assert!(tree.authored_occurrence(formal).is_none());
        assert!(tree.authored_occurrence(item).is_none());
    }

    fn capture_in_scope(unit: UnitId, file: FileId, source: &[u8], scope: u32) -> CodeTree {
        let mut tree = jai_codetree::procedure_header_graph(unit, file, source, None);
        tree.capture_scope = Some(ScopeRef {
            source: jai_base::SourceOwnerIdentity::Instance(unit),
            file,
            scope,
        });
        tree
    }

    #[test]
    fn typechecked_in_process_transport_retains_node_origins_but_wire_bytes_do_not_mint_them() {
        let source = b"answer :: 17;";
        let tree = flat_source_tree(
            UnitId(92),
            FileId(92),
            source.as_slice().into(),
            b"/project/source.jai",
        );
        let pin = jai_codetree::CodeTreeStore::new().publish(tree).unwrap();
        let graph = jai_codetree::CodeGraphImage::close(pin.clone(), |_, _| None).unwrap();
        let original_source = pin.syntax_source(pin.root).unwrap();
        let source_bytes = postcard::to_allocvec(&original_source).unwrap();
        let detached_source: jai_codetree::CodeSyntaxSource =
            postcard::from_bytes(&source_bytes).unwrap();
        assert_eq!(detached_source.location(), original_source.location());
        assert!(detached_source.retained_source().is_none());
        assert!(detached_source.syntax_context().is_none());
        let data = TypecheckedCodeTreeData::from_graph(&graph).unwrap();
        let restored = data.clone().into_code_trees().unwrap();
        let source = restored[0].2.nodes[restored[0].2.root.0 as usize]
            .source
            .retained_source()
            .unwrap();
        assert!(source.0.same_revision(&pin));
        assert_eq!(source.1, pin.tree().root);
        let bytes = postcard::to_allocvec(&data).unwrap();
        let transferred: TypecheckedCodeTreeData = postcard::from_bytes(&bytes).unwrap();
        let transferred = transferred.into_code_trees().unwrap();
        let root = &transferred[0].2.nodes[transferred[0].2.root.0 as usize];
        assert!(root.source.retained_source().is_none());
        assert!(root.source.syntax_context().is_none());
        assert_eq!(
            transferred[0].2.render_node(root.id).unwrap(),
            "answer :: 17;",
        );
    }

    #[test]
    fn provider_issuances_do_not_enter_wire_bytes() {
        let unit = UnitId(92);
        let file = FileId(92);
        let mut tree = captured_code_in_scope(unit, file, b"#code { first: A; second: A; }", 0);
        tree.source_name = Some(b"/project/live.jai".to_vec());
        tree.nodes[tree.root.0 as usize]
            .source
            .authored_mut()
            .unwrap()
            .range = jai_base::TextRange::new(0, tree.source.len());
        let names = tree
            .nodes
            .iter()
            .filter(|node| {
                node.kind == jai_codetree::CodeNodeKind::Ident && node.text.as_deref() == Some("A")
            })
            .map(|node| node.id)
            .collect::<Vec<_>>();
        assert_eq!(names.len(), 2);
        let counter = jai_base::SourceIssuanceCounter::new(92);
        let first = counter.issue();
        let second = counter.issue();
        let provider = jai_codetree::CodeProviderDeclaration {
            owner: CodeSemanticOwner {
                source: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                    unit,
                    instance: UnitInstanceFingerprint([92; 32]),
                }),
                file,
                revision: SourceRevision(3),
            },
            source_issuance: Some(first),
            declaration: 7,
            declaration_fingerprint: [7; 32],
        };
        tree.nodes[names[0].0 as usize].semantic_provider_declaration = Some(provider);
        let other = jai_codetree::CodeProviderDeclaration {
            source_issuance: Some(second),
            ..provider
        };
        tree.nodes[names[1].0 as usize].semantic_provider_declaration = Some(other);
        let source = tree.nodes[names[0].0 as usize]
            .source
            .location()
            .unwrap()
            .clone();
        tree.nodes[names[0].0 as usize]
            .semantic_type_provider_anchors
            .push(jai_codetree::CodeProviderTypeAnchor {
                rendered_range: jai_base::TextRange::new(0, 1),
                source,
                declaration: other,
            });
        let message = CompilerMessageData {
            kind: CompilerMessageKind::Typechecked,
            phase: 2,
            workspace: 0,
            sequence: 1,
            text: Vec::new(),
            location: None,
            payload: CompilerMessagePayload {
                code_tree: Some(TypecheckedCodeTreeData::from_code_tree(&tree).unwrap()),
                ..Default::default()
            },
        };
        let bytes = postcard::to_allocvec(&message).unwrap();
        let mut stable = message.clone();
        for node in &mut stable.payload.code_tree.as_mut().unwrap().nodes {
            if let Some(provider) = &mut node.semantic_provider_declaration {
                provider.source_issuance = None;
            }
            for anchor in &mut node.semantic_type_provider_anchors {
                anchor.declaration.source_issuance = None;
            }
        }
        assert_eq!(postcard::to_allocvec(&stable).unwrap(), bytes);
        let decoded: CompilerMessageData = postcard::from_bytes(&bytes).unwrap();
        let nodes = &decoded.payload.code_tree.as_ref().unwrap().nodes;
        for name in names {
            assert_eq!(
                nodes[name.0 as usize]
                    .semantic_provider_declaration
                    .unwrap()
                    .source_issuance,
                None,
            );
        }
    }

    #[test]
    fn capture_origin_survives_code_snapshots_and_typechecked_worker_transfer() {
        let primary_unit = UnitId(93);
        let primary_file = FileId(93);
        let primary_source = b"#code {}";
        let mut primary = capture_in_scope(primary_unit, primary_file, primary_source, 0);
        primary.source_name = Some(b"/project/main.jai".to_vec());
        primary.nodes[primary.root.0 as usize]
            .source
            .authored_mut()
            .unwrap()
            .range = jai_base::TextRange::new(0, primary_source.len());
        let unit = UnitId(94);
        let file = FileId(94);
        let source = b"#code { answer: int = 17; }";
        let semantic_owner = CodeSemanticOwner {
            source: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                unit,
                instance: UnitInstanceFingerprint([93; 32]),
            }),
            file,
            revision: SourceRevision(4),
        };
        let capture_origin = CodeCaptureOrigin {
            owner: semantic_owner,
            capture: CodeCaptureId(19),
        };
        let provider_declaration = jai_codetree::CodeProviderDeclaration {
            source_issuance: None,
            owner: semantic_owner,
            declaration: 26,
            declaration_fingerprint: [26; 32],
        };
        let mut tree = captured_code_in_scope(unit, file, source, 3);
        tree.source_name = Some(b"/project/lib.jai".to_vec());
        tree.capture_origin = Some(capture_origin);
        tree.semantic_hir_owner = Some(semantic_owner);
        tree.set_semantic_expression_id(tree.root, 27);
        let (int_type, type_source) = tree
            .nodes
            .iter()
            .find(|node| {
                node.kind == jai_codetree::CodeNodeKind::Ident
                    && node.text.as_deref() == Some("int")
            })
            .map(|node| (node.id, node.source.location().unwrap().clone()))
            .expect("captured type name");
        tree.nodes[int_type.0 as usize]
            .semantic_type_provider_anchors
            .push(jai_codetree::CodeProviderTypeAnchor {
                rendered_range: jai_base::TextRange::new(0, 3),
                source: type_source,
                declaration: provider_declaration,
            });

        let snapshot = tree
            .extract_subgraph(tree.root)
            .expect("snapshot of captured Code");
        assert_eq!(snapshot.capture_origin, Some(capture_origin));
        assert_eq!(snapshot.semantic_hir_owner, Some(semantic_owner));

        let worker_graph =
            TypecheckedCodeTreeData::from_code_tree_references(CodeTreeOwnerId(93), &primary, [
                (CodeTreeOwnerId(94), &tree),
                (CodeTreeOwnerId(95), &snapshot),
            ])
            .expect("TYPECHECKED CodeTree closure");
        let bytes = postcard::to_allocvec(&worker_graph).expect("encode worker graph");
        let worker_graph: TypecheckedCodeTreeData =
            postcard::from_bytes(&bytes).expect("decode worker graph");
        let trees = worker_graph
            .into_code_trees()
            .expect("restore worker CodeTrees");

        assert_eq!(trees[0].2.capture_origin, None);
        assert_eq!(trees[1].2.capture_origin, Some(capture_origin));
        assert_eq!(trees[2].2.capture_origin, Some(capture_origin));
        assert_eq!(
            trees[1]
                .2
                .nodes
                .iter()
                .find(|node| {
                    node.kind == jai_codetree::CodeNodeKind::Ident
                        && node.text.as_deref() == Some("int")
                })
                .and_then(|node| node.semantic_type_provider_anchors.first())
                .map(|anchor| anchor.declaration),
            Some(provider_declaration),
            "nested type-name anchors survive TYPECHECKED transfer"
        );
        assert_eq!(
            trees[2]
                .2
                .nodes
                .iter()
                .find(|node| {
                    node.kind == jai_codetree::CodeNodeKind::Ident
                        && node.text.as_deref() == Some("int")
                })
                .and_then(|node| node.semantic_type_provider_anchors.first())
                .map(|anchor| anchor.declaration),
            Some(provider_declaration),
            "nested type-name anchors survive Code snapshots"
        );
        for (_, _, tree) in trees {
            assert!(
                tree.semantic_expression_ids.is_empty(),
                "HIR expression IDs do not cross the worker boundary"
            );
            assert_eq!(
                tree.semantic_hir_owner, None,
                "the HIR owner is restored only with its HIR expression identities"
            );
        }
    }

    #[test]
    fn typechecked_transfer_preserves_colliding_code_node_kinds_and_dot_roles() {
        let source = b"main :: () { continue; remove; value[0]; widget.selected; }";
        let tree = flat_source_tree(
            UnitId(97),
            FileId(97),
            source.as_slice().into(),
            b"/project/main.jai",
        );
        let kind = |wanted: jai_codetree::CodeNodeKind| {
            tree.nodes
                .iter()
                .find(|node| node.kind == wanted)
                .expect("source node")
        };
        let subscript = kind(jai_codetree::CodeNodeKind::Subscript);
        assert_eq!(subscript.operator_type, Some(500));
        let dot = tree
            .nodes
            .iter()
            .find(|node| {
                node.kind == jai_codetree::CodeNodeKind::BinaryOperator
                    && node.operator_type == Some(u32::from(b'.'))
            })
            .expect("dot operator node");
        assert!(dot.child(jai_codetree::CodeChildRole::BinaryLeft).is_some());
        assert!(
            dot.child(jai_codetree::CodeChildRole::BinaryRight)
                .is_some()
        );

        let worker = TypecheckedCodeTreeData::from_code_tree(&tree).expect("TYPECHECKED graph");
        for (wanted, tag) in [
            (jai_codetree::CodeNodeKind::Continue, 11u8),
            (jai_codetree::CodeNodeKind::Remove, 11u8),
            (jai_codetree::CodeNodeKind::Subscript, 5u8),
            (jai_codetree::CodeNodeKind::BinaryOperator, 5u8),
        ] {
            let node = tree.nodes.iter().find(|node| node.kind == wanted).unwrap();
            let serialized = &worker.nodes[node.id.0 as usize];
            assert_eq!(serialized.kind, tag);
            let canonical = jai_codetree::JaiCodeNodeKindTag::from_value(tag)
                .unwrap()
                .into_code_node_kind();
            let expected_detail = (canonical.as_ref() != Some(&wanted)).then(|| wanted.clone());
            assert_eq!(serialized.kind_detail, expected_detail);
        }

        let bytes = postcard::to_allocvec(&worker).expect("serialize TYPECHECKED graph");
        let decoded: TypecheckedCodeTreeData =
            postcard::from_bytes(&bytes).expect("deserialize TYPECHECKED graph");
        let restored = decoded
            .into_code_trees()
            .expect("restore exact CodeTree kinds")[0]
            .2
            .clone();
        for wanted in [
            jai_codetree::CodeNodeKind::Continue,
            jai_codetree::CodeNodeKind::Remove,
            jai_codetree::CodeNodeKind::Subscript,
        ] {
            assert!(restored.nodes.iter().any(|node| node.kind == wanted));
        }
        let restored_dot = restored
            .nodes
            .iter()
            .find(|node| {
                node.kind == jai_codetree::CodeNodeKind::BinaryOperator
                    && node.operator_type == Some(u32::from(b'.'))
            })
            .expect("restored dot");
        assert!(
            restored_dot
                .child(jai_codetree::CodeChildRole::BinaryLeft)
                .is_some()
        );
        assert!(
            restored_dot
                .child(jai_codetree::CodeChildRole::BinaryRight)
                .is_some()
        );

        let mut wrong_detail = worker.clone();
        let subscript = wrong_detail
            .nodes
            .iter_mut()
            .find(|node| {
                node.kind == 5 && node.kind_detail == Some(jai_codetree::CodeNodeKind::Subscript)
            })
            .expect("serialized subscript");
        subscript.kind_detail = Some(jai_codetree::CodeNodeKind::Literal);
        assert!(
            wrong_detail
                .into_code_trees()
                .unwrap_err()
                .contains("invalid kind metadata")
        );
    }

    #[test]
    fn typechecked_transfer_uses_canonical_context_tags_and_refuses_noncanonical_tags() {
        for (tag, expected) in [
            (8, jai_codetree::CodeNodeKind::Context),
            (24, jai_codetree::CodeNodeKind::MakeVarargs),
        ] {
            let canonical = jai_codetree::JaiCodeNodeKindTag::from_value(tag).unwrap();
            assert_eq!(canonical.into_code_node_kind(), Some(expected.clone()));
            let (encoded_tag, detail) = TypecheckedCodeTreeData::kind_data(&expected);
            assert_eq!(encoded_tag, tag);
            assert_eq!(detail, None);
            assert_eq!(
                TypecheckedCodeTreeData::decode_kind(tag, None, 0).unwrap(),
                expected
            );
        }

        let source = b"main :: () {}";
        let tree = flat_source_tree(
            UnitId(98),
            FileId(98),
            source.as_slice().into(),
            b"/project/main.jai",
        );
        let baseline = TypecheckedCodeTreeData::from_code_tree(&tree).unwrap();
        let mut missing_detail = baseline.clone();
        missing_detail.nodes[0].kind = 0;
        assert!(
            missing_detail
                .into_code_trees()
                .unwrap_err()
                .contains("missing kind metadata")
        );

        let mut unknown_tag = baseline;
        unknown_tag.nodes[0].kind = 13;
        assert!(
            unknown_tag
                .into_code_trees()
                .unwrap_err()
                .contains("unknown TYPECHECKED CodeTree node kind 13")
        );
    }

    #[test]
    fn wire_kind_detail_is_lossless_for_every_internal_tag_alias() {
        use jai_codetree::CodeNodeKind;
        use jai_parse::DirectiveKind;

        let aliases = [
            (CodeNodeKind::Break, 11u8),
            (CodeNodeKind::Continue, 11),
            (CodeNodeKind::Remove, 11),
            (CodeNodeKind::BinaryOperator, 5),
            (CodeNodeKind::Subscript, 5),
            (CodeNodeKind::Line, 0),
            (CodeNodeKind::Directive(DirectiveKind::CallerLocation), 44),
            (CodeNodeKind::Directive(DirectiveKind::Location), 44),
            (CodeNodeKind::Directive(DirectiveKind::BakeArguments), 35),
            (CodeNodeKind::Directive(DirectiveKind::BakeConstants), 35),
            (
                CodeNodeKind::Directive(DirectiveKind::DynamicSpecialize),
                35,
            ),
            (CodeNodeKind::Directive(DirectiveKind::Library), 37),
            (CodeNodeKind::Directive(DirectiveKind::ForeignLibrary), 37),
            (
                CodeNodeKind::Directive(DirectiveKind::ForeignSystemLibrary),
                37,
            ),
            (CodeNodeKind::Directive(DirectiveKind::ScopeFile), 42),
            (CodeNodeKind::Directive(DirectiveKind::ScopeModule), 42),
            (CodeNodeKind::Directive(DirectiveKind::ScopeExport), 42),
            (CodeNodeKind::Directive(DirectiveKind::If), 10),
            (CodeNodeKind::Directive(DirectiveKind::Ifx), 10),
        ];
        for (kind, expected_tag) in aliases {
            let (tag, detail) = TypecheckedCodeTreeData::kind_data(&kind);
            assert_eq!(tag, expected_tag, "{kind:?}");
            let canonical = jai_codetree::JaiCodeNodeKindTag::from_value(tag)
                .unwrap()
                .into_code_node_kind();
            let expected_detail = (canonical.as_ref() != Some(&kind)).then(|| kind.clone());
            assert_eq!(detail, expected_detail, "{kind:?}");
            assert_eq!(
                TypecheckedCodeTreeData::decode_kind(tag, detail, 0).unwrap(),
                kind
            );
        }

        let extension = CodeNodeKind::Extension {
            tag: "expr::Opaque".into(),
        };
        let (tag, detail) = TypecheckedCodeTreeData::kind_data(&extension);
        assert_eq!(tag, 0);
        assert_eq!(detail, Some(extension.clone()));
        assert_eq!(
            TypecheckedCodeTreeData::decode_kind(tag, detail, 0).unwrap(),
            extension
        );
    }

    #[test]
    fn typechecked_worker_transfer_retains_unknown_code_flag_bits() {
        use jai_codetree::{
            CodeIfFlags, CodeNodeData, CodeNodeKind, CodeProcedureFlags, CodeStaticIfFlags,
        };

        let unit = UnitId(96);
        let file = FileId(96);
        let source = b"#code { if true {} helper :: (x: int) { return; }; }";
        let mut tree = captured_code_in_scope(unit, file, source, 3);
        tree.source_name = Some(b"/project/flags.jai".to_vec());
        tree.nodes[tree.root.0 as usize]
            .source
            .authored_mut()
            .unwrap()
            .range = jai_base::TextRange::new(0, source.len());
        let flags = CodeNodeFlags::from_bits_retain(0xC000_0001);
        let if_bits = 0x8000_0005_u32;
        let static_if_bits = 0x8000_0001_u32;
        let conditional = tree
            .nodes
            .iter_mut()
            .find(|node| node.kind == CodeNodeKind::If)
            .expect("captured if node");
        conditional.flags = flags;
        let metadata = CodeNodeData::If {
            flags: CodeIfFlags::from_bits_retain(if_bits),
            static_flags: CodeStaticIfFlags::from_bits_retain(static_if_bits),
        };
        // Postcard writes the existing If variant index, then the two raw u32 fields.
        assert_eq!(
            postcard::to_allocvec(&metadata).unwrap(),
            postcard::to_allocvec(&(11_u32, if_bits, static_if_bits)).unwrap()
        );
        conditional.metadata = metadata.clone();

        let procedure_bits = 0x8000_0000_0000_0008_u64;
        let header = tree
            .nodes
            .iter_mut()
            .find(|node| node.kind == CodeNodeKind::ProcedureHeader)
            .expect("captured procedure header");
        header.procedure_flags = CodeProcedureFlags::from_bits_retain(procedure_bits);
        let header_index = header.id.0 as usize;

        let worker_graph = TypecheckedCodeTreeData::from_code_tree_references(
            CodeTreeOwnerId(96),
            &tree,
            std::iter::empty::<(CodeTreeOwnerId, &CodeTree)>(),
        )
        .expect("TYPECHECKED CodeTree graph");
        let bytes = postcard::to_allocvec(&worker_graph).expect("encode worker graph");
        let worker_graph: TypecheckedCodeTreeData =
            postcard::from_bytes(&bytes).expect("decode worker graph");
        assert_eq!(
            worker_graph.nodes[header_index].procedure_flags,
            procedure_bits
        );
        let trees = worker_graph
            .into_code_trees()
            .expect("restore worker CodeTrees");

        let restored = trees[0]
            .2
            .nodes
            .iter()
            .find(|node| node.kind == CodeNodeKind::If)
            .expect("restored if node");
        assert_eq!(restored.flags, flags);
        assert_eq!(restored.metadata, metadata);
        assert_eq!(
            trees[0].2.nodes[header_index].procedure_flags.bits(),
            procedure_bits
        );
    }
}
