#![forbid(unsafe_code)]
#![cfg_attr(test, feature(variant_count))]

mod authored;
pub use authored::{
    admitted_declaration_tree, has_procedure_header, project_macro_body, project_source_code,
    revised_body_tree,
};
mod builder;
mod capture;
mod capture_bindings;
#[expect(
    dead_code,
    reason = "Generated block and bake enums include ABI tags not produced by source projection"
)]
mod code_node_data_flags;
mod fragment;
pub use fragment::{fragment_tree, struct_definition_tree};
mod image;
mod literal;
mod macro_template;
mod node;
mod node_flags;
mod node_source;
mod procedure_header;
mod schema;
mod store;
#[cfg(any(test, feature = "test-fixtures"))]
pub mod test_fixtures;
#[cfg(test)]
mod test_support;
mod tree;

pub use builder::CodeProjectionError;
pub use capture::CaptureError;
pub use capture_bindings::{CapturedCodeEnvironment, CodeCaptureEnvironment};
pub use code_node_data_flags::{
    CodeDeclarationFlags, CodeDirectiveCodeFlags, CodeDirectiveImportFlags,
    CodeDirectiveLibraryFlags, CodeDirectiveRunFlags, CodeEnumFlags, CodeForFlags, CodeIdentFlags,
    CodeIfFlags, CodeProcedureCallFlags, CodeProcedureFlags, CodeReturnFlags, CodeStaticIfFlags,
    CodeStructFlags, CodeTypeInstantiationFlags,
};
pub use image::{
    CodeGraphImage, CodeGraphImageError, CodeGraphRevisionIdentity, CodeRevisionIdentity,
};
pub use literal::CodeLiteralValue;
pub use macro_template::{
    MacroBinder, MacroBinderId, MacroBindingKind, MacroIdentifier, MacroIdentifierRole,
    MacroIteratorSlot, MacroTemplate,
};
pub use node::{
    CodeAggregateBinder, CodeArgumentModifier, CodeChildRole, CodeFormalBinder, CodeFormalSpread,
    CodeFormalSyntax, CodeNode, CodeNodeChild, CodeNodeData, CodeNodeDataValue, CodeNodeField,
    CodeNodeId, CodeNodeKind, CodeNodeReference, CodeNodeReferenceField, CodePolySyntax,
    CodeProcedureAbi, CodeProcedureCallMetadata, CodeProvidedImportType, CodeProviderDeclaration,
    CodeProviderDeclarationKind, CodeProviderTypeAnchor, CodeRunMode, CodeRunSyntax, CodeSource,
    CodeSyntaxContextId, CodeTreeOwnerId, CodeTypeConstraint, JaiCodeNodeKindTag,
};
pub use node_flags::CodeNodeFlags;
pub use node_source::{
    AuthoredSyntax, AuthoredSyntaxOccurrence, CodeNodeSource, CodePresentation,
    CodePresentationSlot, CodeSourceText, CodeSyntaxSource, FlatOccurrences,
    GraphPresentationBacking, PresentationBuffer, PresentationSourceRef, PresentationTransfer,
    PresentationTransferBuilder, PresentationTransferReader,
};
include!("../generated/code_tree_fields.rs");
include!("../generated/code_tree_roles.rs");
pub use procedure_header::{
    ProcedureHeaderDeclaration, SyntheticProcedureHeader, append_retained_procedure_header,
    append_synthetic_procedure_header_nodes, procedure_header_graph,
};
pub use store::{
    CodeHandle, CodeNodeChildHandle, CodeNodeHandle, CodeNodeSnapshot, CodeTreeJournal,
    CodeTreeStore, CodeTreeStoreCheckpoint, CodeTreeVersionReservation, PreparedCodeTreeGroup,
    PublishedCodeTree,
};
pub use tree::{
    CODE_SCHEMA_VERSION, CodeArgument, CodeCaptureId, CodeCaptureOrigin, CodeClassification,
    CodeDescriptorCapture, CodeLoopControlTarget, CodeOccurrenceRole, CodeRenderedName,
    CodeRenderedOrigins, CodeRenderedProviderDeclaration, CodeSchemaVersion, CodeSemanticOwner,
    CodeSourceCoordinates, CodeTree, CodeTreeError, CodeTreeVersion, ScopeRef, TypeFingerprint,
};
