//! TYPECHECKED message entries, validation of procedure headers against their shared
//! CodeTree, and their publication.

use std::collections::BTreeSet;

use jai_codetree::CodeProcedureFlags;

use crate::{
    WorkspaceError, WorkspaceHandle, WorkspaceMessageKind, WorkspaceMessagePayload, WorkspaceStore,
};

fn code_tree_note_texts(
    graph: &jai_codetree::CodeTree,
    node: &jai_codetree::CodeNode,
) -> Result<Option<Vec<Vec<u8>>>, jai_parse::StringLiteralError> {
    let notes = node
        .child_edges
        .iter()
        .filter(|edge| {
            matches!(
                edge.role,
                jai_codetree::CodeChildRole::DeclarationNote(_)
                    | jai_codetree::CodeChildRole::ProcedureHeaderNote(_)
                    | jai_codetree::CodeChildRole::StructNote(_)
                    | jai_codetree::CodeChildRole::EnumNote(_)
            )
        })
        .filter_map(|edge| graph.nodes.get(edge.node.0 as usize))
        .map(jai_codetree::CodeNode::note_text)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(notes.into_iter().collect())
}

fn note_texts(spellings: &[String]) -> Result<Vec<Vec<u8>>, jai_parse::StringLiteralError> {
    spellings
        .iter()
        .map(|spelling| jai_parse::decode_note_text(spelling.as_bytes()))
        .collect()
}

/// Location fields of a TYPECHECKED procedure header.
///
/// Code_Node's own source coordinates live in its nested `location` record.
/// TYPECHECKED's procedure-header wire entry retains the same single location
/// record; it does not synthesize flat Code_Node fields.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct TypecheckedHeaderLocation {
    pub fully_pathed_filename: String,
    pub l0: i64,
    pub c0: i64,
    pub l1: i64,
    pub c1: i64,
}

/// Structured procedure header on a TYPECHECKED message.
///
/// `Typechecked(Code_Procedure_Header)` wraps the header in `.expression`.
/// The name, flags and location belong to that header. Consumers filter on
/// TYPE_ONLY and COMPILER_GENERATED and read signatures through `*Type_Info`.
///
/// `type_info_id` references the existing Type_Info image rather than
/// re-encoding Type_Info bytes on the wire.
/// `None` means the producer did not stamp a type — name-only summaries convert
/// with `None`, never by inventing a TypeInfo from a name.
/// `argument_count` and `notes` are the source header's parameter and note
/// projections used by TYPECHECKED consumers.
/// `foreign_library` and `foreign_symbol` preserve the declaring procedure's
/// effective `#foreign` linkage; empty strings mean those values are absent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypecheckedProcedureHeader {
    pub name: String,
    /// `Compiler_Procedure_Flags`. Empty for name-only producers.
    pub procedure_flags: CodeProcedureFlags,
    /// Typed reference into the Type_Info store or published Type_Info image.
    pub type_info_id: Option<jai_semantic_model::TypeInfoId>,
    pub location: Option<TypecheckedHeaderLocation>,
    pub argument_count: usize,
    /// Complete source spellings; Compiler message materialization decodes them.
    pub notes: Vec<String>,
    /// Root node in the source-owned TYPECHECKED graph carried by the message.
    /// `None` is retained only for name-only producers; VM materialization
    /// rejects such a header instead of shortening the result array.
    pub code_root: Option<u32>,
    pub foreign_library: String,
    pub foreign_symbol: String,
}

impl From<String> for TypecheckedProcedureHeader {
    fn from(name: String) -> Self {
        Self {
            name,
            procedure_flags: CodeProcedureFlags::empty(),
            type_info_id: None,
            location: None,
            argument_count: 0,
            notes: Vec::new(),
            code_root: None,
            foreign_library: String::new(),
            foreign_symbol: String::new(),
        }
    }
}

impl From<&str> for TypecheckedProcedureHeader {
    fn from(name: &str) -> Self {
        Self::from(name.to_owned())
    }
}

impl PartialEq<str> for TypecheckedProcedureHeader {
    fn eq(&self, other: &str) -> bool {
        self.name == other
    }
}

impl PartialEq<&str> for TypecheckedProcedureHeader {
    fn eq(&self, other: &&str) -> bool {
        self.name == *other
    }
}

struct TypecheckedBatch {
    declarations: Vec<TypecheckedCodeEntry>,
    all: Vec<u32>,
    procedure_headers: Vec<TypecheckedProcedureHeader>,
    code_tree: Option<jai_codetree::CodeGraphImage>,
}

impl TypecheckedBatch {
    fn validate(&self) -> Result<(), String> {
        let Some(image) = self.code_tree.as_ref() else {
            if self
                .procedure_headers
                .iter()
                .any(|header| header.code_root.is_some())
                || self
                    .declarations
                    .iter()
                    .any(|entry| entry.code_root.is_some())
                || !self.all.is_empty()
            {
                return Err("TYPECHECKED entries contain CodeTree roots without a graph".to_owned());
            }
            return Ok(());
        };
        let graph = image.primary().tree();
        jai_comptime_protocol::TypecheckedCodeTreeData::validate_typechecked_code_tree(graph)?;
        if !self.all.is_empty() {
            if self.all.first().copied() != Some(graph.root.0) {
                return Err("TYPECHECKED all entries do not start at the source root".to_owned());
            }
            let mut seen = BTreeSet::new();
            for node in &self.all {
                if graph.nodes.get(*node as usize).is_none() || !seen.insert(*node) {
                    return Err(format!(
                        "TYPECHECKED all entries contain an invalid or duplicate CodeTree node {node}"
                    ));
                }
            }
        }
        for (index, entry) in self.declarations.iter().enumerate() {
            let Some(code_root) = entry.code_root else {
                continue;
            };
            let node = graph.nodes.get(code_root as usize).ok_or_else(|| {
                format!("TYPECHECKED declaration {index} CodeTree root {code_root} is missing")
            })?;
            if !matches!(
                node.kind,
                jai_codetree::CodeNodeKind::Declaration
                    | jai_codetree::CodeNodeKind::CompoundDeclaration
            ) {
                return Err(format!(
                    "TYPECHECKED declaration {index} CodeTree root {code_root} is {:?}, not a declaration statement",
                    node.kind
                ));
            }
            let notes = code_tree_note_texts(graph, node).map_err(|error| {
                format!(
                    "invalid TYPECHECKED declaration {index} CodeTree note at byte {}: {error}",
                    error.offset
                )
            })?;
            let expected = note_texts(&entry.notes).map_err(|error| {
                format!(
                    "invalid TYPECHECKED declaration {index} note at byte {}: {error}",
                    error.offset
                )
            })?;
            if notes.as_ref() != Some(&expected) {
                return Err(format!(
                    "TYPECHECKED declaration {index} notes do not match CodeTree root {code_root}"
                ));
            }
        }
        for (index, header) in self.procedure_headers.iter().enumerate() {
            let code_root = header.code_root.ok_or_else(|| {
                format!(
                    "TYPECHECKED header {index} ({}) is missing its CodeTree root",
                    header.name
                )
            })?;
            let node = graph.nodes.get(code_root as usize).ok_or_else(|| {
                format!("TYPECHECKED header {index} CodeTree root {code_root} is missing")
            })?;
            if node.kind != jai_codetree::CodeNodeKind::ProcedureHeader {
                return Err(format!(
                    "TYPECHECKED header {index} CodeTree root {code_root} is {:?}, not ProcedureHeader",
                    node.kind
                ));
            }
            if node.text.as_deref() != Some(header.name.as_str()) {
                return Err(format!(
                    "TYPECHECKED header {index} name {:?} does not match CodeTree root {code_root} name {:?}",
                    header.name, node.text
                ));
            }
            if node.type_info_id != header.type_info_id {
                return Err(format!(
                    "TYPECHECKED header {index} Type_Info image id does not match CodeTree root {code_root}"
                ));
            }
            if node.procedure_flags != header.procedure_flags {
                return Err(format!(
                    "TYPECHECKED header {index} procedure flags do not match CodeTree root {code_root}"
                ));
            }
            if usize::try_from(node.procedure_argument_count).ok() != Some(header.argument_count) {
                return Err(format!(
                    "TYPECHECKED header {index} argument count does not match CodeTree root {code_root}"
                ));
            }
            let notes = code_tree_note_texts(graph, node).map_err(|error| {
                format!(
                    "invalid TYPECHECKED header {index} CodeTree note at byte {}: {error}",
                    error.offset
                )
            })?;
            let expected = note_texts(&header.notes).map_err(|error| {
                format!(
                    "invalid TYPECHECKED header {index} note at byte {}: {error}",
                    error.offset
                )
            })?;
            if notes.as_ref() != Some(&expected) {
                return Err(format!(
                    "TYPECHECKED header {index} notes do not match CodeTree root {code_root}"
                ));
            }

            let location = header.location.as_ref().ok_or_else(|| {
                format!("TYPECHECKED header {index} is missing its source location")
            })?;
            let (source_name, _) = graph
                .presentation_name(node.id)
                .ok_or_else(|| format!("TYPECHECKED header {index} has no source backing"))?;
            let source_name = source_name.filter(|name| !name.is_empty()).ok_or_else(|| {
                format!("TYPECHECKED header {index} is missing its exact source filename")
            })?;
            let source = graph
                .source_coordinates(node.id)
                .map_err(|_| format!("TYPECHECKED header {index} has no source bytes"))?
                .ok_or_else(|| format!("TYPECHECKED header {index} has no source occurrence"))?;
            if location.fully_pathed_filename.as_bytes() != source_name {
                return Err(format!(
                    "TYPECHECKED header {index} filename does not match the CodeTree source name"
                ));
            }
            if location.l0 != i64::from(source.start.line) + 1
                || location.c0 != i64::from(source.start.column) + 1
                || location.l1 != i64::from(source.end.line) + 1
                || location.c1 != i64::from(source.end.column) + 1
            {
                return Err(format!(
                    "TYPECHECKED header {index} location does not match CodeTree root {code_root}"
                ));
            }
        }
        Ok(())
    }
}

/// Structured TYPECHECKED entry for `declarations`, `procedure_bodies`, and `structs`.
///
/// The wrapper's `.expression` carries the declaration, body or struct.
/// A body references its header; a struct exposes its `defined_type`.
/// Types refer to the shared Type_Info image. Locations use the same path
/// and coordinate record as procedure headers. Notes store `Code_Note.text`
/// without the leading `@`.
///
/// `type_info_id: None` is honest absence for name-only producers. Deriving a
/// TypeInfo id from a bare name is forbidden. `notes: []` is honest absence —
/// never invent a note from a declaration name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypecheckedCodeEntry {
    pub name: String,
    /// Typed reference to the Type_Info record in the store or published image.
    /// For declarations: the declared type (`expression.type`).
    /// For structs: the struct Type_Info (`expression.defined_type`).
    /// For procedure_bodies: the procedure type (`expression.header.type`).
    pub type_info_id: Option<jai_semantic_model::TypeInfoId>,
    pub location: Option<TypecheckedHeaderLocation>,
    /// Complete source spellings in source order; empty when none are stamped.
    /// Compiler message materialization decodes their `Code_Note.text` values.
    pub notes: Vec<String>,
    /// Root node in the source-owned TYPECHECKED CodeTree, when available.
    pub code_root: Option<u32>,
}

impl From<String> for TypecheckedCodeEntry {
    fn from(name: String) -> Self {
        Self {
            name,
            type_info_id: None,
            location: None,
            notes: Vec::new(),
            code_root: None,
        }
    }
}

impl From<&str> for TypecheckedCodeEntry {
    fn from(name: &str) -> Self {
        Self::from(name.to_owned())
    }
}

impl PartialEq<str> for TypecheckedCodeEntry {
    fn eq(&self, other: &str) -> bool {
        self.name == other
    }
}

impl PartialEq<&str> for TypecheckedCodeEntry {
    fn eq(&self, other: &&str) -> bool {
        self.name == *other
    }
}

impl WorkspaceStore {
    /// Publish the semantic declaration summary produced by a workspace
    /// analysis.  The payload is supplied by Sema instead of being fabricated
    /// from the human-readable message text, so consumers can distinguish an
    /// empty field from a genuinely empty source result.
    ///
    /// `procedure_headers` accept structured headers (name, flags, type-info
    /// image id, location). `declarations` / `procedure_bodies` / `structs`
    /// accept structured `TypecheckedCodeEntry` values (name, type-info image
    /// id, location, notes). A bare name (`String` / `&str`) converts to a
    /// name-only entry with `type_info_id: None` and empty `notes` — honest
    /// absence, not invented TypeInfo or notes. Producers that know the real
    /// stamp (sema) pass fully filled entries.
    pub fn report_typechecked(
        &mut self,
        handle: WorkspaceHandle,
        declarations: impl IntoIterator<Item = impl Into<TypecheckedCodeEntry>>,
        all: impl IntoIterator<Item = u32>,
        procedure_headers: impl IntoIterator<Item = impl Into<TypecheckedProcedureHeader>>,
        procedure_bodies: impl IntoIterator<Item = impl Into<TypecheckedCodeEntry>>,
        structs: impl IntoIterator<Item = impl Into<TypecheckedCodeEntry>>,
    ) -> Result<(), WorkspaceError> {
        self.report_typechecked_with_code_tree(
            handle,
            declarations,
            all,
            procedure_headers,
            None,
            procedure_bodies,
            structs,
        )
    }

    pub fn report_typechecked_with_code_tree(
        &mut self,
        handle: WorkspaceHandle,
        declarations: impl IntoIterator<Item = impl Into<TypecheckedCodeEntry>>,
        all: impl IntoIterator<Item = u32>,
        procedure_headers: impl IntoIterator<Item = impl Into<TypecheckedProcedureHeader>>,
        code_tree: Option<jai_codetree::CodeGraphImage>,
        procedure_bodies: impl IntoIterator<Item = impl Into<TypecheckedCodeEntry>>,
        structs: impl IntoIterator<Item = impl Into<TypecheckedCodeEntry>>,
    ) -> Result<(), WorkspaceError> {
        let declarations: Vec<TypecheckedCodeEntry> =
            declarations.into_iter().map(Into::into).collect();
        let all = all.into_iter().collect::<Vec<_>>();
        let procedure_headers = procedure_headers.into_iter().map(Into::into).collect();
        let procedure_bodies = procedure_bodies.into_iter().map(Into::into).collect();
        let structs = structs.into_iter().map(Into::into).collect();
        let typechecked_batch = TypecheckedBatch {
            declarations,
            all,
            procedure_headers,
            code_tree,
        };
        typechecked_batch
            .validate()
            .map_err(WorkspaceError::InvalidMessage)?;
        let TypecheckedBatch {
            declarations,
            all,
            procedure_headers,
            code_tree,
        } = typechecked_batch;
        let text = format!("typechecked {} declaration(s)", declarations.len());
        self.push_message_draft(
            handle,
            super::messages::WorkspaceMessageDraft::ordinary(
                WorkspaceMessageKind::Typechecked,
                text,
                WorkspaceMessagePayload::Typechecked {
                    declarations,
                    all,
                    procedure_headers,
                    code_tree: code_tree.map(Box::new),
                    procedure_bodies,
                    structs,
                },
            ),
        )
    }
}

#[cfg(test)]
mod message_tests;
