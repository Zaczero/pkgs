//! Projection of canonical Compiler fields into typed Code operations.

use jai_codetree::code_tree_schema::FieldOperation as Field;
use jai_codetree::{
    CodeChildRole, CodeNodeField as Data, CodeNodeKind, CodeNodeReferenceField as Reference,
};

use crate::{CodeLiteralValuesPlan, CodeMember, CodeNodeSourceField};

impl CodeMember {
    /// Interpret a field admitted from the canonical Compiler schema.
    ///
    /// The caller supplies the schema's child role and, only for the literal
    /// union, its admitted semantic layout. Field names alone confer no schema
    /// authority.
    pub fn from_schema(
        operation: Field,
        kind: Option<&CodeNodeKind>,
        role: Option<CodeChildRole>,
        literal: impl FnOnce() -> Option<CodeLiteralValuesPlan>,
    ) -> Option<Self> {
        Some(match operation {
            Field::NodeKind => Self::NodeKind,
            Field::NodeFlags => Self::NodeFlags,
            Field::NodeType => Self::NodeType,
            Field::NodeSerial => Self::NodeSerial,
            Field::NodeLocation => Self::NodeSource(CodeNodeSourceField::Location),
            Field::OperatorType => Self::OperatorType,
            Field::ProcedureFlags => Self::ProcedureFlags,
            Field::IdentFlags => Self::NodeDataField(Data::IdentFlags),
            Field::DeclarationFlags => Self::NodeDataField(Data::DeclarationFlags),
            Field::TypeInstantiationFlags => Self::NodeDataField(Data::TypeInstantiationFlags),
            Field::ProcedureCallFlags => Self::NodeDataField(Data::ProcedureCallFlags),
            Field::BlockType => Self::NodeDataField(Data::BlockType),
            Field::ExpressionQueryKind => Self::NodeDataField(Data::ExpressionQueryKind),
            Field::TypeQueryKind => Self::NodeDataField(Data::TypeQueryKind),
            Field::ReturnFlags => Self::NodeDataField(Data::ReturnFlags),
            Field::ForFlags => Self::NodeDataField(Data::ForFlags),
            Field::IfFlags => Self::NodeDataField(Data::IfFlags),
            Field::StaticIfFlags => Self::NodeDescriptionField(Data::StaticIfFlags),
            Field::StructFlags => Self::NodeDataField(Data::StructFlags),
            Field::EnumFlags => Self::NodeDataField(Data::EnumFlags),
            Field::CaseFallthrough => Self::NodeDataField(Data::CaseFallthrough),
            Field::DirectiveCodeFlags => Self::NodeDataField(Data::DirectiveCodeFlags),
            Field::DirectiveLocationIsCaller => Self::NodeDataField(Data::DirectiveLocationCaller),
            Field::DirectiveInsertIsInternal => {
                Self::NodeDescriptionField(Data::DirectiveInsertInternal)
            },
            Field::DirectiveScopeType => Self::NodeDataField(Data::DirectiveScopeType),
            Field::DirectiveRunFlags => Self::NodeDataField(Data::DirectiveRunFlags),
            Field::DirectiveRunAssertionString => {
                Self::NodeDataField(Data::DirectiveRunAssertionString)
            },
            Field::DirectiveName => Self::NodeDataField(Data::DirectiveName),
            Field::DirectiveImportName => Self::NodeDataField(Data::DirectiveImportName),
            Field::DirectiveImportFlags => Self::NodeDataField(Data::DirectiveImportFlags),
            Field::DirectiveImportType => Self::NodeDataField(Data::DirectiveImportType),
            Field::DirectiveLoadShortName => Self::NodeDataField(Data::DirectiveLoadShortName),
            Field::DirectiveLoadFilename => Self::NodeDescriptionField(Data::DirectiveLoadFilename),
            Field::DirectiveLoadText => Self::NodeDescriptionField(Data::DirectiveLoadText),
            Field::DirectiveLoadFlags => Self::NodeDataField(Data::DirectiveLoadFlags),
            Field::DirectiveLibraryName => Self::NodeDataField(Data::DirectiveLibraryName),
            Field::DirectiveLibraryFlags => Self::NodeDataField(Data::DirectiveLibraryFlags),
            Field::DirectiveWildcardIndex => Self::NodeDataField(Data::DirectiveWildcardIndex),
            Field::DirectiveBakeType => Self::NodeDataField(Data::DirectiveBakeType),
            Field::LoopControlType => Self::NodeDataField(Data::LoopControlType),
            Field::ExtractIndex => Self::NodeDataField(Data::ExtractIndex),
            Field::MakeVarargsElementType => {
                Self::NodeDescriptionField(Data::MakeVarargsElementType)
            },
            Field::MakeVarargsNonNative => Self::NodeDescriptionField(Data::MakeVarargsNonNative),
            Field::AsmB1 => Self::NodeDescriptionField(Data::AssemblyB1),
            Field::AsmB2 => Self::NodeDescriptionField(Data::AssemblyB2),
            Field::AsmB3 => Self::NodeDescriptionField(Data::AssemblyB3),
            Field::ProcedureBodyHeader => Self::NodeReferenceField(Reference::ProcedureBodyHeader),
            Field::ForMacroExpansionProcedureCall => {
                Self::NodeDescriptionReferenceField(Reference::ForMacroExpansionProcedureCall)
            },
            Field::LiteralString => Self::LiteralString,
            Field::LiteralValueType => Self::LiteralValueType,
            Field::LiteralValues => Self::LiteralValues { plan: literal()? },
            Field::LiteralValueFlags => Self::LiteralValueFlags { plan: literal()? },
            Field::NamedNode => {
                if kind == Some(&CodeNodeKind::Ident) {
                    Self::IdentName
                } else {
                    Self::NodeName
                }
            },
            Field::DeclarationExpression => Self::DeclarationExpression,
            Field::DeclarationTypeInst => Self::DeclarationTypeInst,
            Field::DeclarationNotes => Self::DeclarationNotes,
            Field::ProcedureExpression => Self::ProcedureExpression,
            Field::ResolvedProcedureExpression => Self::ResolvedProcedureExpression,
            Field::ArgumentsSorted => Self::ArgumentsSorted,
            Field::MacroExpansionBlock => Self::MacroExpansionBlock,
            Field::NumReturnValuesReceived => Self::NumReturnValuesReceived,
            Field::Arguments => {
                if kind == Some(&CodeNodeKind::Return) {
                    Self::ReturnArguments
                } else {
                    Self::ProcedureArguments
                }
            },
            Field::CommaArguments => Self::CommaSeparatedArguments,
            Field::ProcedureHeaderArguments => Self::ProcedureHeaderArguments,
            Field::ProcedureHeaderReturns => Self::ProcedureHeaderReturns,
            Field::ProcedureHeaderNotes => Self::ProcedureHeaderNotes,
            Field::ProcedureHeaderBody => Self::ProcedureHeaderBody,
            Field::StructNotes => Self::StructNotes,
            Field::EnumNotes => Self::EnumNotes,
            Field::BlockMembers => Self::BlockMembers,
            Field::BlockStatements => Self::BlockStatements,
            Field::TypeInstantiationResult => Self::TypeInstantiationResult,
            Field::Child => Self::Child(role?),
            Field::ChildList => Self::ChildList(role?),
        })
    }
}
