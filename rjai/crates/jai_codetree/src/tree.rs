//! The Code tree: structural validation, sidecar metadata and its
//! invalidation, subgraph materialization, and source-preserving rendering.

use std::collections::{BTreeMap, BTreeSet};

use jai_base::{FileId, SourceOwnerIdentity, SourceRevision, TextRange, UnitId};
use serde::{Deserialize, Serialize};

use crate::literal::parse_literal;
use crate::{
    CodeLiteralValue, CodeNode, CodeNodeFlags, CodeNodeHandle, CodeNodeId, CodeNodeKind,
    CodeNodeReference, CodeNodeSnapshot, CodeTreeOwnerId, MacroBinderId,
};

pub const CODE_SCHEMA_VERSION: CodeSchemaVersion = CodeSchemaVersion(1);

/// One source argument projected from a call or return node. The name is a
/// separate identifier node so `Compiler.Code_Argument` can expose the exact
/// parser-owned spelling without rebuilding syntax from source text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CodeArgument {
    pub expression: CodeNodeId,
    pub name: Option<CodeNodeId>,
}

/// The actual syntax target of a loop transfer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CodeLoopControlTarget<'tree> {
    /// Transfer to the innermost applicable loop.
    Nearest,
    /// The identifier node naming the target loop, borrowed from this tree.
    Named(&'tree CodeNode),
}

/// A syntax occurrence's role in its enclosing Code graph.
///
/// The role belongs to an incoming edge, not the shared node. `Expression`
/// and `StructArgument` identifiers perform lookup; `SyntaxName` identifiers
/// are labels or binders. Compound target lists carry the declaration's
/// inherited modifier until each target edge selects its own role.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CodeOccurrenceRole {
    /// An expression or type operand; an identifier is a lookup.
    Expression,
    /// An identifier spelling used as a label, selector or binding.
    SyntaxName,
    /// A struct literal argument, whose assignment left side is a field label.
    StructArgument,
    /// A compound declaration's targets and their inherited modifier.
    CompoundTargets(crate::CodeArgumentModifier),
    /// A node reachable through a non-owning description reference; its
    /// preserved provenance may be retained without inventing a lookup.
    Description,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
pub struct CodeSchemaVersion(pub u32);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
pub struct CodeTreeVersion(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
pub struct TypeFingerprint(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ScopeRef {
    pub source: SourceOwnerIdentity<UnitId>,
    pub file: FileId,
    pub scope: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct CodeSemanticOwner {
    /// Exact source ownership, independent of the current lexical use or bindings.
    pub source: SourceOwnerIdentity,
    pub file: FileId,
    pub revision: SourceRevision,
}

impl CodeSemanticOwner {
    /// Source domain used by owner-issued HIR declarations and scopes.
    pub fn source_domain(self) -> SourceOwnerIdentity<UnitId> {
        self.source.map_instance(|owner| owner.unit)
    }

    /// Owner of retained diagnostic and materialized source coordinates.
    pub fn source_origin_owner(self) -> SourceOwnerIdentity<jai_base::UnitInstanceFingerprint> {
        self.source.map_instance(|owner| owner.instance)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodeRenderedProviderDeclaration {
    pub range: TextRange,
    pub kind: crate::CodeProviderDeclarationKind,
    /// The occurrence in the tree supplied to the render operation. Resolve
    /// its lexical origin through that retained tree, not diagnostic `source`
    /// coordinates: a composite tree can contain different capture environments.
    pub node: CodeNodeId,
    pub source: crate::CodeSource,
    pub declaration: crate::CodeProviderDeclaration,
}

/// An identifier's exact occurrence in rendered output. The node is
/// interpreted in the supplied tree, including any retained lexical origin.
/// This does not claim that the name has an unchanged selected provider.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodeRenderedName {
    pub range: TextRange,
    pub node: CodeNodeId,
}

/// Source correspondence collected by the same traversal that emits the bytes.
#[derive(Clone, Debug, Default)]
pub struct CodeRenderedOrigins {
    pub providers: Vec<CodeRenderedProviderDeclaration>,
    pub names: Vec<CodeRenderedName>,
    /// Directives and calls that can introduce source. Their relative path
    /// base follows the syntax even when identifier lookup is rebound.
    pub source_sites: Vec<(TextRange, CodeNodeId)>,
}

// A revision needs syntax, not the donor's bindings. Display rendering
// needs no syntax annotations, even if a tool asks for lookup ranges.
struct RenderAnchors<'a> {
    remaining_occurrences: usize,
    byte_limit: usize,
    origins: Option<&'a mut CodeRenderedOrigins>,
    roles: Option<&'a mut Vec<jai_parse::GeneratedRole>>,
}

/// Per render, count syntax occurrences, not unique nodes: even empty
/// spellings can cause exponential work when children are shared.
const RENDER_OCCURRENCES: jai_base::ResourceLimit = jai_base::ResourceLimit {
    variable: "JAI_CODE_RENDER_OCCURRENCES",
    default: 1024 * 1024,
};
/// Rendered source bytes per operation, within the TextRange coordinate domain.
const RENDER_BYTES: jai_base::ResourceLimit = jai_base::ResourceLimit {
    variable: "JAI_CODE_RENDER_BYTES",
    default: 64 * 1024 * 1024,
};

impl Default for RenderAnchors<'_> {
    fn default() -> Self {
        Self {
            remaining_occurrences: RENDER_OCCURRENCES.configured(),
            byte_limit: RENDER_BYTES.configured().min(u32::MAX as usize),
            origins: None,
            roles: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
pub struct CodeCaptureId(pub u32);

/// Source identity of the capture whose contextual syntax this tree carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct CodeCaptureOrigin {
    pub owner: CodeSemanticOwner,
    pub capture: CodeCaptureId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum CodeClassification {
    Expression,
    Statement,
    Declaration,
    Type,
    Block,
    ProcedureHeader,
    ProcedureBody,
    Unknown,
}

/// Zero-based byte positions in one exact Code source backing. The end is
/// inclusive; an empty range has the same start and end position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CodeSourceCoordinates {
    pub file: jai_base::FileId,
    pub start: jai_base::LinePosition,
    pub end: jai_base::LinePosition,
}

/// Expected descriptor family for the first node view of an authored capture.
/// The workspace must authenticate the exact revision before issuing it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CodeDescriptorCapture {
    /// The original definition can also issue checked child descriptors.
    DefinitionProcedure,
    Procedure,
    Struct,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodeTree {
    pub root: CodeNodeId,
    pub nodes: Vec<CodeNode>,
    pub source: crate::CodeSourceText,
    /// Inert transferred backing corresponding to `source`, when received
    /// from a shared table. This grants no source or capture authority.
    pub presentation_buffer: Option<crate::GraphPresentationBacking>,
    /// Exact source identity for graphs that crossed a compiler boundary.
    /// Ordinary expression trees may leave this absent.
    pub source_name: Option<Vec<u8>>,
    pub capture_scope: Option<ScopeRef>,
    /// Capture occurrence carried through CodeTree snapshots. This identifies
    /// lexical syntax only; semantic expression metadata remains separate.
    pub capture_origin: Option<CodeCaptureOrigin>,
    /// Original checked bindings, interpreted in their retained semantic source.
    /// This is compiler metadata, not exported Code schema data.
    pub capture_bindings: crate::CapturedCodeEnvironment,
    /// This hint grants no lookup and does not transfer to wire or edited trees.
    pub descriptor_capture: Option<CodeDescriptorCapture>,
    /// Semantic expression identity attached by the compiler at capture time.
    /// This is compiler bookkeeping, not part of the VM-facing Code schema.
    pub semantic_expression_ids: BTreeMap<CodeNodeId, u32>,
    /// HIR identity domain for declaration and expression ids. Captured syntax
    /// can retain its source owner while semantic facts are remapped.
    pub semantic_hir_owner: Option<CodeSemanticOwner>,
    /// Nodes emitted directly from expression syntax, in construction order.
    /// This is the structural slot list used by sema to attach exact HIR
    /// identities to block captures.
    pub expression_node_ids: Vec<CodeNodeId>,
    /// Original flat syntax product and occurrence IDs, absent on wire graphs.
    #[doc(hidden)]
    pub flat_occurrences: crate::FlatOccurrences,
    pub classification: CodeClassification,
    pub root_type: Option<TypeFingerprint>,
    pub schema_version: CodeSchemaVersion,
    pub version: CodeTreeVersion,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CodeTreeError {
    #[error("Code syntax exceeds the compiler stack budget.")]
    CompilerStack,
    #[error("Code rendering exceeds the {variable} limit.")]
    RenderLimit { variable: &'static str },
    #[error("The Code syntax is empty.")]
    Empty,
    #[error("The referenced Code node does not exist.")]
    UnknownNode(CodeNodeId),
    /// A `Code` handle named a root other than its tree's.
    #[error("The supplied Code node is not the root of this Code value.")]
    RootMismatch {
        expected: CodeNodeId,
        actual: CodeNodeId,
    },
    #[error("Only a procedure call or return can supply arguments.")]
    InvalidArgumentsNode(CodeNodeId),
    #[error("Argument names and values are not correctly paired or ordered.")]
    InvalidArgumentRoles(CodeNodeId),
    #[error("A Code node is stored in the wrong graph position.")]
    InvalidNodeId {
        expected: CodeNodeId,
        actual: CodeNodeId,
    },
    #[error("A Code node refers to a child that does not exist.")]
    InvalidChild {
        parent: CodeNodeId,
        child: CodeNodeId,
    },
    #[error("A Code node assigns the same child field more than once.")]
    DuplicateChildRole {
        parent: CodeNodeId,
        role: crate::CodeChildRole,
    },
    #[error("An indexed Code child list is missing or out of order.")]
    IndexedChildRoleMismatch {
        parent: CodeNodeId,
        expected: crate::CodeChildRole,
        actual: crate::CodeChildRole,
    },
    #[error("The block's member or statement list has missing or out-of-order entries.")]
    BlockChildIndexMismatch {
        parent: CodeNodeId,
        role: crate::CodeChildRole,
        expected: u32,
        actual: u32,
    },
    #[error("The {} node contains a child in a field that this syntax does not support.", .kind.jai_code_node_kind_name())]
    InvalidChildRole {
        parent: CodeNodeId,
        kind: CodeNodeKind,
        role: crate::CodeChildRole,
        location: Option<Box<crate::CodeSource>>,
    },
    #[error("Only a comma-separated argument occurrence can declare or assign its target.")]
    InvalidArgumentModifier {
        parent: CodeNodeId,
        role: crate::CodeChildRole,
    },
    #[error("A child lies outside its enclosing syntax.")]
    InvalidChildRange {
        parent: CodeNodeId,
        child: CodeNodeId,
    },
    #[error("Expected a {} node, but received {}.", .expected.jai_code_node_kind_name(), .actual.jai_code_node_kind_name())]
    WrongNodeKind {
        node: CodeNodeId,
        expected: CodeNodeKind,
        actual: CodeNodeKind,
    },
    /// The requested node is not a break, continue, or remove transfer.
    #[error("The Code node is not a loop transfer.")]
    NotLoopControl(CodeNodeId),
    #[error("The named Code node has no source identifier to edit.")]
    InvalidNamedNode(CodeNodeId),
    #[error("The Code node belongs to a different Code revision.")]
    ForeignHandle {
        expected: CodeTreeVersion,
        actual: CodeTreeVersion,
    },
    #[error("The Code node is not a literal of the required form.")]
    InvalidLiteral(CodeNodeId),
    #[error("The query kind is not recognized or is not supported as editable syntax.")]
    InvalidQueryKind(CodeNodeId),
    #[error("The EXTRACT node has no explicit signed index.")]
    MissingExtractIndex(CodeNodeId),
    #[error("The operator node has no operator selection.")]
    MissingOperatorType(CodeNodeId),
    #[error("The operator selection is not recognized.")]
    InvalidOperatorType { node: CodeNodeId, value: u32 },
    #[error("A non-operator node contains an operator selection.")]
    OperatorTypeOnNonOperator(CodeNodeId),
    /// A run directive combines mutually exclusive execution modifiers.
    #[error("#run modifiers `host` and `stallable` are mutually exclusive.")]
    InvalidRunModifiers(CodeNodeId),
    #[error("A Code type directive has inconsistent modifiers or target.")]
    InvalidTypeDirective(CodeNodeId),
    #[error("The polymorphic type's binder or constraint does not match its syntax operands.")]
    InvalidTypeConstraint(CodeNodeId),
    #[error("The operator's source spelling is missing.")]
    MissingOperatorToken(CodeNodeId),
    #[error("The Code node's source range is invalid.")]
    InvalidSourceRange { node: CodeNodeId, range: TextRange },
    #[error("The Code occurrence has no valid source presentation backing.")]
    MissingPresentationSource(CodeNodeId),
    #[error("The Code occurrence slots do not match their syntax roles or source backing.")]
    InvalidPresentationSlots(CodeNodeId),
    #[error("A Code provider declaration anchor has an invalid range.")]
    InvalidProviderDeclarationAnchor { node: CodeNodeId, range: TextRange },
    #[error("The Code node belongs to a different source owner.")]
    SourceUnitMismatch {
        node: CodeNodeId,
        expected: SourceOwnerIdentity<UnitId>,
        actual: SourceOwnerIdentity<UnitId>,
    },
    #[error("The Code syntax contains a cycle through owned children.")]
    Cycle(CodeNodeId),
    #[error("A Code node is not reachable from the root.")]
    UnreachableNode(CodeNodeId),
    #[error("The Code revision has already been published.")]
    DuplicateVersion(CodeTreeVersion),
    #[error(
        "The Code publication batch contains {drafts} drafts, but reserved {reserved} revisions."
    )]
    ReservationCountMismatch { reserved: usize, drafts: usize },
    #[error("A Code draft does not use its reserved revision.")]
    ReservationVersionMismatch {
        expected: CodeTreeVersion,
        actual: CodeTreeVersion,
    },
    #[error("The Code publication reservation belongs to a different owner.")]
    ReservationAllocatorMismatch { owner: CodeTreeOwnerId },
    #[error("The Code edits belong to a different owner.")]
    JournalIssuerMismatch {
        expected: CodeTreeOwnerId,
        actual: CodeTreeOwnerId,
    },
    #[error("No further Code revisions can be allocated.")]
    VersionSpaceExhausted,
    #[error("The Code syntax uses an incompatible schema.")]
    SchemaMismatch {
        expected: CodeSchemaVersion,
        actual: CodeSchemaVersion,
    },
    #[error("The Code revision is no longer available.")]
    StaleHandle(CodeTreeVersion),
    #[error("The macro's identifier bindings do not cover its syntax exactly.")]
    IncompleteMacroIdentifierRoles {
        identifier_nodes: Vec<CodeNodeId>,
        recorded_nodes: Vec<CodeNodeId>,
    },
    #[error("Expected macro identifier {}, but received {}.", quoted_text(.expected), quoted_text(.actual))]
    MacroIdentifierTextMismatch {
        node: CodeNodeId,
        expected: String,
        actual: String,
    },
    #[error("The macro's declaration binding list is inconsistent.")]
    InvalidMacroBinders {
        expected: Vec<MacroBinderId>,
        recorded: Vec<MacroBinderId>,
    },
    #[error("A macro identifier refers to a declaration binding that does not exist.")]
    InvalidMacroBinderReference {
        node: CodeNodeId,
        binder: MacroBinderId,
    },
}

fn quoted_text(text: &str) -> String {
    format!(
        "\"{}\"",
        text.chars()
            .flat_map(char::escape_default)
            .collect::<String>()
    )
}

impl CodeTree {
    /// Visit non-owning references within this tree and to other revisions.
    ///
    /// The owner and version identify a revision but do not keep it alive;
    /// graph closure retains the corresponding pins.
    ///
    /// Owned syntax is deliberately excluded; it is traversed through the
    /// graph's owned-child relation. Stops on the visitor's first error.
    pub(crate) fn try_for_each_graph_reference<E>(
        &self,
        mut visit: impl FnMut(CodeNodeReference) -> Result<(), E>,
    ) -> Result<(), E> {
        for node in &self.nodes {
            node.try_for_each_reference(&mut visit)?;
        }
        Ok(())
    }

    pub fn arguments(&self, node: CodeNodeId) -> Result<Vec<CodeArgument>, CodeTreeError> {
        use crate::CodeChildRole as Role;

        let node_data = self.node(node)?;
        let call = match node_data.kind {
            CodeNodeKind::ProcedureCall => true,
            CodeNodeKind::Return => false,
            _ => return Err(CodeTreeError::InvalidArgumentsNode(node)),
        };
        // Edges may arrive in any order. Establish the dense expression indices
        // before attaching names; never size storage from an unchecked role.
        let mut expressions = node_data
            .child_edges
            .iter()
            .filter_map(|edge| match (call, edge.role) {
                (true, Role::CallArgumentExpression(index))
                | (false, Role::ReturnArgumentExpression(index)) => Some((index, edge.node)),
                _ => None,
            })
            .collect::<Vec<_>>();
        expressions.sort_unstable_by_key(|&(index, _)| index);
        let mut arguments = Vec::with_capacity(expressions.len());
        for (index, expression) in expressions {
            if usize::try_from(index).ok() != Some(arguments.len()) {
                return Err(CodeTreeError::InvalidArgumentRoles(node));
            }
            arguments.push(CodeArgument {
                expression,
                name: None,
            });
        }
        for edge in &node_data.child_edges {
            let (index, call_name) = match edge.role {
                Role::CallArgumentName(index) => (index, true),
                Role::ReturnArgumentName(index) => (index, false),
                _ => continue,
            };
            let argument = arguments
                .get_mut(index as usize)
                .ok_or(CodeTreeError::InvalidArgumentRoles(node))?;
            if self.node(edge.node)?.kind != CodeNodeKind::Ident {
                return Err(CodeTreeError::InvalidArgumentRoles(node));
            }
            if call_name == call && argument.name.is_none() {
                argument.name = Some(edge.node);
            }
        }
        Ok(arguments)
    }

    pub fn set_semantic_expression_id(&mut self, node: CodeNodeId, expression: u32) {
        self.semantic_expression_ids.insert(node, expression);
    }

    pub fn semantic_expression_id(&self, node: CodeNodeId) -> Option<u32> {
        self.semantic_expression_ids.get(&node).copied()
    }

    pub fn remap_semantic_expression_ids(
        &mut self,
        expressions: &BTreeMap<u32, u32>,
        owner: CodeSemanticOwner,
    ) {
        self.semantic_expression_ids = self
            .semantic_expression_ids
            .iter()
            .filter_map(|(node, expression)| {
                expressions.get(expression).map(|mapped| (*node, *mapped))
            })
            .collect();
        self.semantic_hir_owner = Some(owner);
    }

    // Each edit reports whether it changed the node; only a change drops the
    // typed metadata recorded for the node and its ancestors.

    pub fn set_declaration_name(
        &mut self,
        id: CodeNodeId,
        name: String,
    ) -> Result<bool, CodeTreeError> {
        if let Some(declaration) = self.aggregate_declaration(id) {
            let changed = self.set_declaration_name(declaration, name.clone())?;
            let node = self.node_mut(id)?;
            let own_changed = node.text.as_deref() != Some(name.as_str());
            node.text = Some(name);
            if own_changed {
                self.invalidate_metadata_from(id, true);
            }
            return Ok(changed || own_changed);
        }
        let node = self.node(id)?;
        // A header already stores its binder, never a signature to parse.
        if node.kind == CodeNodeKind::ProcedureHeader {
            return self.set_text(id, Some(name));
        }
        if !matches!(
            &node.kind,
            CodeNodeKind::Declaration | CodeNodeKind::Struct | CodeNodeKind::Enum
        ) {
            return Err(CodeTreeError::InvalidNamedNode(id));
        }
        let current_name = if node.kind == CodeNodeKind::Declaration {
            self.declaration_name(id)?
        } else {
            node.text.clone().unwrap_or_default()
        };
        if current_name == name {
            return Ok(false);
        }
        let aggregate = self.declared_aggregate(id);
        let aggregate_name = aggregate.map(|_| name.clone());

        self.node_mut(id)?.text = Some(name);
        self.invalidate_metadata_from(id, true);
        if let Some((child, name)) = aggregate.zip(aggregate_name) {
            self.node_mut(child)?.text = Some(name);
            self.invalidate_metadata_from(child, true);
        }
        Ok(true)
    }

    /// Render a node and return exact output ranges for provider-anchored
    /// declaration and type occurrences in that revision.
    pub fn render_node_with_provider_declarations(
        &self,
        id: CodeNodeId,
    ) -> Result<(String, Vec<CodeRenderedProviderDeclaration>), CodeTreeError> {
        let (rendered, origins) = self.render_node_with_origins(id)?;
        Ok((rendered, origins.providers))
    }

    /// Render display text with provider and lexical ranges in that text's
    /// UTF-8 bytes. For source replay, use [`Self::render_bytes_with_origins`].
    pub fn render_node_with_origins(
        &self,
        id: CodeNodeId,
    ) -> Result<(String, CodeRenderedOrigins), CodeTreeError> {
        let (rendered, origins) = self.render_with_origins::<true>(id)?;
        Ok((
            String::from_utf8(rendered).expect("UTF-8 display rendering"),
            origins,
        ))
    }

    /// Replay exact source bytes with provider and lexical ranges indexing
    /// those same bytes. An edit can clear a selected provider without
    /// erasing its lexical origin.
    pub fn render_bytes_with_origins(
        &self,
        id: CodeNodeId,
    ) -> Result<(Vec<u8>, CodeRenderedOrigins), CodeTreeError> {
        self.render_with_origins::<false>(id)
    }

    /// Replay Code with its syntactic decisions. In contrast, rendering a
    /// string and inserting it as text lets the parser decide afresh.
    /// Request lexical origins for a splice, not a procedure revision.
    pub fn render_generated(
        &self,
        id: CodeNodeId,
        origins: Option<&mut CodeRenderedOrigins>,
    ) -> Result<jai_parse::GeneratedSource, CodeTreeError> {
        let mut roles = Vec::new();
        let bytes = self.render_node_inner::<false>(id, &mut RenderAnchors {
            origins,
            roles: Some(&mut roles),
            ..Default::default()
        })?;
        Ok(jai_parse::GeneratedSource {
            bytes: bytes.into(),
            roles,
        })
    }

    fn render_with_origins<const UTF8: bool>(
        &self,
        id: CodeNodeId,
    ) -> Result<(Vec<u8>, CodeRenderedOrigins), CodeTreeError> {
        let mut origins = CodeRenderedOrigins::default();
        let rendered = self.render_node_inner::<UTF8>(id, &mut RenderAnchors {
            origins: Some(&mut origins),
            ..Default::default()
        })?;
        origins.providers.sort_by_key(|anchor| {
            (
                anchor.range.start,
                anchor.range.end,
                anchor.kind,
                anchor.declaration,
            )
        });
        origins.providers.dedup();
        origins
            .names
            .sort_by_key(|name| (name.range.start, name.range.end, name.node));
        origins.names.dedup();
        Ok((rendered, origins))
    }

    /// A guest replacement is already a name. Only an unchanged authored
    /// spelling has lexical continuations, grouping or array-binder trivia.
    pub fn identifier_name(&self, id: CodeNodeId) -> Result<String, CodeTreeError> {
        let node = self.node_of_kind(id, CodeNodeKind::Ident)?;
        let text = node.text.as_deref().unwrap_or_default();
        let plain = || text.trim().trim_matches('`').to_owned();
        let crate::CodeNodeData::Ident {
            name_token: Some(token),
            ..
        } = node.metadata
        else {
            return if node.text.is_some() {
                Ok(plain())
            } else {
                Ok(self.node_text(id)?.trim().trim_matches('`').to_owned())
            };
        };
        let outer = match node.presentation {
            crate::CodePresentation::GroupedToken(token) => token,
            _ => {
                node.source
                    .location()
                    .ok_or(CodeTreeError::MissingPresentationSource(id))?
                    .range
            },
        };
        let source = self
            .source_backing(id)
            .ok_or(CodeTreeError::MissingPresentationSource(id))?;
        // Non-UTF-8 trivia can prevent caching the complete source as text.
        let spelling = source.get(outer.start as usize..outer.end as usize).ok_or(
            CodeTreeError::InvalidSourceRange {
                node: id,
                range: outer,
            },
        )?;
        if node.text.is_some() && spelling != text.as_bytes() {
            return Ok(plain());
        }
        let raw = source.get(token.start as usize..token.end as usize).ok_or(
            CodeTreeError::InvalidSourceRange {
                node: id,
                range: token,
            },
        )?;
        let name = jai_parse::identifier_continuation_text(raw)
            .ok_or(CodeTreeError::InvalidNamedNode(id))?;
        let prefix = if token.start == outer.start {
            ""
        } else if spelling.starts_with(b"$$") {
            "$$"
        } else {
            "$"
        };
        Ok(format!("{prefix}{}", name.trim_matches('`')))
    }

    /// The editable binder, separate from the complete authored occurrence.
    pub fn declaration_name(&self, id: CodeNodeId) -> Result<String, CodeTreeError> {
        let node = self.node_of_kind(id, CodeNodeKind::Declaration)?;
        let original = self.declaration_binder(id)?.map(|(_, bytes)| bytes);
        // A bare type definition shares its binder with the nested type.
        // Its declaration stores only edits, even a replacement that happens
        // to equal the raw token. Formals and fields can store that token.
        if let Some(text) = node.text.as_deref()
            && (original != Some(text.as_bytes()) || self.declared_aggregate(id).is_some())
        {
            return Ok(text.to_owned());
        }
        let Some(spelling) = original else {
            return Ok(String::new());
        };
        Ok(jai_parse::identifier_continuation_text(spelling)
            .ok_or(CodeTreeError::InvalidNamedNode(id))?
            .into_owned())
    }

    fn declaration_binder(
        &self,
        id: CodeNodeId,
    ) -> Result<Option<(TextRange, &[u8])>, CodeTreeError> {
        let node = self.node(id)?;
        let crate::CodeNodeData::Declaration {
            binder_range: Some(range),
            ..
        } = node.metadata
        else {
            return Ok(None);
        };
        let scope = node
            .source
            .location()
            .ok_or(CodeTreeError::MissingPresentationSource(id))?;
        if range.start < scope.range.start || range.end > scope.range.end || range.is_empty() {
            return Err(CodeTreeError::InvalidSourceRange { node: id, range });
        }
        let bytes = self
            .source_backing(id)
            .ok_or(CodeTreeError::MissingPresentationSource(id))?
            .get(range.start as usize..range.end as usize)
            .ok_or(CodeTreeError::InvalidSourceRange { node: id, range })?;
        Ok(Some((range, bytes)))
    }

    fn source_procedure_name(
        &self,
        id: CodeNodeId,
    ) -> Result<Option<(TextRange, String)>, CodeTreeError> {
        let node = self.node(id)?;
        let Some(location) = node.source.location() else {
            return Ok(None);
        };
        let range = location.range;
        let source = self
            .source_backing(id)
            .ok_or(CodeTreeError::MissingPresentationSource(id))?
            .get(range.start as usize..range.end as usize)
            .ok_or(CodeTreeError::InvalidSourceRange { node: id, range })?;
        Ok(parsed_procedure_name(source)
            .map(|(name_range, name)| (name_range.shifted(range.start), name)))
    }

    /// The second name slot of a bare quoted aggregate definition. A type
    /// annotation or an aggregate grafted from another quote is not a binder.
    pub fn declared_aggregate(&self, id: CodeNodeId) -> Option<CodeNodeId> {
        use crate::CodeChildRole as Role;
        let declaration = self.node_of_kind(id, CodeNodeKind::Declaration).ok()?;
        let ty = self
            .node_of_kind(
                declaration.child(Role::DeclarationType)?,
                CodeNodeKind::TypeInstantiation,
            )
            .ok()?;
        let aggregate = self.node(ty.child(Role::TypeValuedExpression)?).ok()?;
        if !matches!(aggregate.kind, CodeNodeKind::Struct | CodeNodeKind::Enum) {
            return None;
        }
        let backing = self.presentation_backing_key(id)?;
        let span = ty.source.location()?.range;
        if self.presentation_backing_key(ty.id)? != backing
            || self.presentation_backing_key(aggregate.id)? != backing
            || aggregate.source.location()?.range != span
        {
            return None;
        }
        let crate::CodeNodeData::Declaration {
            binder_range: Some(range),
            ..
        } = declaration.metadata
        else {
            return None;
        };
        (aggregate.metadata.aggregate_binder()
            == Some(crate::CodeAggregateBinder::Declaration(range)))
        .then_some(aggregate.id)
    }

    // Only the Rust editor needs a reverse lookup for an explicit child edit.
    fn aggregate_declaration(&self, id: CodeNodeId) -> Option<CodeNodeId> {
        let crate::CodeAggregateBinder::Declaration(range) =
            self.node(id).ok()?.metadata.aggregate_binder()?
        else {
            return None;
        };
        self.nodes.iter().find_map(|node| {
            let crate::CodeNodeData::Declaration { binder_range, .. } = node.metadata else {
                return None;
            };
            (binder_range == Some(range) && self.declared_aggregate(node.id) == Some(id))
                .then_some(node.id)
        })
    }

    fn source_text_range_with_name<const UTF8: bool>(
        &self,
        id: CodeNodeId,
        source_range: TextRange,
        name_range: Option<TextRange>,
        name: &str,
    ) -> Result<Vec<u8>, CodeTreeError> {
        let source = self
            .source_backing(id)
            .ok_or(CodeTreeError::MissingPresentationSource(id))?
            .get(source_range.start as usize..source_range.end as usize)
            .ok_or(CodeTreeError::InvalidSourceRange {
                node: id,
                range: source_range,
            })?;
        let Some(name_range) = name_range else {
            return Ok([
                name.as_bytes(),
                &*self.source_render_bytes::<UTF8>(id, source_range),
            ]
            .concat());
        };
        if name_range.start < source_range.start || name_range.end > source_range.end {
            return Err(CodeTreeError::InvalidNamedNode(id));
        }
        let start = (name_range.start - source_range.start) as usize;
        let end = (name_range.end - source_range.start) as usize;
        let Some(prefix) = source.get(..start) else {
            return Err(CodeTreeError::InvalidNamedNode(id));
        };
        let Some(suffix) = source.get(end..) else {
            return Err(CodeTreeError::InvalidNamedNode(id));
        };
        Ok([
            &*render::render_bytes_for::<UTF8>(prefix),
            name.as_bytes(),
            &*render::render_bytes_for::<UTF8>(suffix),
        ]
        .concat())
    }

    fn render_child_ranges(&self, id: CodeNodeId) -> Result<Vec<TextRange>, CodeTreeError> {
        let node = self
            .nodes
            .get(id.0 as usize)
            .ok_or(CodeTreeError::UnknownNode(id))?;
        let parent = self.source_location(id).map(|location| location.range);
        let mut ranges = self
            .children_with_ranges(node)
            .map(|(edge, range)| {
                self.nodes
                    .get(edge.node.0 as usize)
                    .ok_or(CodeTreeError::InvalidChild {
                        parent: id,
                        child: edge.node,
                    })?;
                let range = range?;
                let parent = parent.ok_or(CodeTreeError::MissingPresentationSource(id))?;
                if range.start < parent.start || range.end > parent.end {
                    return Err(CodeTreeError::InvalidChildRange {
                        parent: id,
                        child: edge.node,
                    });
                }
                Ok(range)
            })
            .collect::<Result<Vec<_>, _>>()?;
        ranges.sort_by_key(|range| (range.start, range.end));
        if matches!(node.presentation, crate::CodePresentation::Parsed)
            && ranges
                .array_windows::<2>()
                .any(|[left, right]| left == right)
        {
            let parent = parent.ok_or(CodeTreeError::MissingPresentationSource(id))?;
            let mut candidates = self
                .nodes
                .iter()
                .filter(|candidate| candidate.id != id)
                .filter_map(|candidate| candidate.source.location().map(|source| source.range))
                .filter(|range| range.start >= parent.start && range.end <= parent.end)
                .collect::<Vec<_>>();
            // Visit containers first. Only a new furthest end can be maximal.
            candidates.sort_unstable_by_key(|range| (range.start, std::cmp::Reverse(range.end)));
            let mut furthest = None;
            candidates.retain(|range| {
                if furthest.is_some_and(|end| end >= range.end) {
                    return false;
                }
                furthest = Some(range.end);
                true
            });
            if candidates.len() == node.child_edges.len() {
                ranges = candidates;
            }
        }
        Ok(ranges)
    }
}

/// A presented declaration owns its first binding. Never rename a declaration
/// inside its initializer or a parameter just because it has the desired kind.
fn declaration_spelling(
    parsed: &jai_parse::Parsed<'_>,
) -> Option<(jai_parse::NodeId, Option<jai_parse::NodeId>)> {
    use jai_parse::NodeView as V;
    let tree = &parsed.tree;
    let mut item = tree.file_items()?.next()?;
    if let V::Using { target, .. } = tree.node(item) {
        item = target;
    }
    let V::Declaration { declaration, .. } = tree.node(item) else {
        return None;
    };
    let mut place = tree.list(declaration.targets).next()?;
    if let V::Target { place: inner, .. } = tree.node(place) {
        place = inner;
    }
    if !matches!(tree.node(place), V::Name { .. } | V::OperatorName { .. }) {
        return None;
    }
    let value = tree
        .list(declaration.values)
        .next()
        .map(|id| crate::authored::procedure_value(parsed.lexed.tokens(), tree, id).unwrap_or(id));
    Some((place, value))
}

fn parsed_procedure_name(source: &[u8]) -> Option<(TextRange, String)> {
    use jai_parse::NodeView as V;
    let parsed = jai_parse::parse_outline(jai_base::FileId(0), source);
    let (place, value) = declaration_spelling(&parsed)?;
    let value = value.map(|id| parsed.tree.node(id));
    let range = parsed.tree.span(place);
    if !matches!(value, Some(V::Procedure { .. })) {
        return None;
    }
    let name = crate::authored::procedure_name(parsed.lexed.tokens(), source, &parsed.tree, place)?;
    Some((range, name))
}

impl CodeTree {
    /// The first arena node for each exact semantic declaration in any of the requested roles.
    pub fn semantic_declaration_roots(&self, kinds: &[CodeNodeKind]) -> BTreeMap<u32, CodeNodeId> {
        let mut roots = BTreeMap::new();
        for node in &self.nodes {
            if kinds.contains(&node.kind)
                && let Some(declaration) = node.semantic_declaration_id
            {
                roots.entry(declaration).or_insert(node.id);
            }
        }
        roots
    }
}

mod edit;
mod render;
mod source;
mod synthesized;
#[cfg(test)]
mod tests;
mod traversal;
mod validate;
