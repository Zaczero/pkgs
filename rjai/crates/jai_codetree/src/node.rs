//! The public Code node schema.

use jai_base::{FileId, SourceOrigin, TextRange, TicketSource, TypeInfoId, UnitId};
use jai_parse::DirectiveKind;
use serde::{Deserialize, Serialize};

use crate::{
    CodeDeclarationFlags, CodeDirectiveCodeFlags, CodeDirectiveImportFlags,
    CodeDirectiveLibraryFlags, CodeDirectiveRunFlags, CodeEnumFlags, CodeForFlags, CodeIdentFlags,
    CodeIfFlags, CodeLiteralValue, CodeNodeFlags, CodeProcedureCallFlags, CodeProcedureFlags,
    CodeReturnFlags, CodeStaticIfFlags, CodeStructFlags, CodeTypeInstantiationFlags,
};

/// Exact provider declaration identity retained by a captured Code node.
///
/// A HIR-local id cannot identify a declaration after Code crosses owners.
/// The issuing source version and owner identify the declaration. Its
/// fingerprint describes content and does not authorize a different row.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct CodeProviderDeclaration {
    pub owner: crate::CodeSemanticOwner,
    #[serde(skip)]
    pub source_issuance: Option<jai_base::SourceIssuanceId>,
    pub declaration: u32,
    pub declaration_fingerprint: [u8; 32],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum CodeProviderDeclarationKind {
    Value,
    Type,
}

/// A type-name anchor within one childless `Type` node's rendered spelling.
///
/// Qualified type members keep their captured base declaration so
/// member lookup cannot bind against a shadowing insertion-site type.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodeProviderTypeAnchor {
    pub rendered_range: TextRange,
    pub source: CodeSource,
    pub declaration: CodeProviderDeclaration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
pub struct CodeNodeId(pub u32);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
pub struct CodeTreeOwnerId(pub u64);

impl CodeTreeOwnerId {
    pub(crate) fn fresh() -> Self {
        static NEXT_ID: TicketSource = TicketSource::new();
        Self(
            NEXT_ID
                .try_issue()
                .expect("CodeTree owner identity space exhausted")
                .get(),
        )
    }
}

/// A node in this tree or in another CodeTree owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum CodeNodeReference {
    Local(CodeNodeId),
    Owned {
        owner: CodeTreeOwnerId,
        handle: crate::CodeNodeHandle,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
pub struct CodeSyntaxContextId(pub u32);

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodeProcedureCallMetadata {
    pub resolved_procedure_expression: Option<CodeNodeReference>,
    /// One optional expression per resolved-header formal, in declaration
    /// order. A null entry represents the variadic formal.
    pub arguments_sorted: Vec<Option<CodeNodeReference>>,
    pub macro_expansion_block: Option<CodeNodeReference>,
    pub num_return_values_received: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum CodeNodeField {
    IdentFlags,
    DeclarationFlags,
    TypeInstantiationFlags,
    ProcedureCallFlags,
    BlockType,
    ReturnFlags,
    ExpressionQueryKind,
    TypeQueryKind,
    ForFlags,
    IfFlags,
    StaticIfFlags,
    StructFlags,
    EnumFlags,
    CaseFallthrough,
    DirectiveCodeFlags,
    DirectiveLocationCaller,
    DirectiveInsertInternal,
    DirectiveScopeType,
    DirectiveBakeType,
    DirectiveRunFlags,
    DirectiveRunAssertionString,
    DirectiveName,
    DirectiveImportName,
    DirectiveImportFlags,
    DirectiveImportType,
    DirectiveLoadShortName,
    DirectiveLoadFilename,
    DirectiveLoadText,
    DirectiveLoadFlags,
    DirectiveLibraryName,
    DirectiveLibraryFlags,
    DirectiveWildcardIndex,
    LoopControlType,
    ExtractIndex,
    MakeVarargsElementType,
    MakeVarargsNonNative,
    AssemblyB1,
    AssemblyB2,
    AssemblyB3,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum CodeNodeReferenceField {
    ForMacroExpansionProcedureCall,
    ProcedureBodyHeader,
}

/// Binder syntax retained for a procedure or aggregate formal.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CodeFormalBinder {
    Polymorphic,
    CompileTime,
}

/// Source placement of a formal's variadic marker.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CodeFormalSpread {
    Leading,
    BeforeType,
}

/// The relation selected by an explicit type constraint.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CodeTypeConstraint {
    /// The candidate must satisfy the selected subtype constraint.
    Subtype,
    /// The candidate must satisfy the selected interface constraint.
    Interface,
    /// The constraint is an anonymous structural type.
    AnonymousStruct,
}

/// Syntax that belongs to a formal declaration but is not a checked fact.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodeFormalSyntax {
    pub binder: Option<CodeFormalBinder>,
    pub is_using: bool,
    pub using_only: Option<Vec<String>>,
    pub spread: Option<CodeFormalSpread>,
    pub constraint: Option<CodeTypeConstraint>,
    pub inferred: bool,
    pub must: bool,
}

/// Binder and optional restriction in a polymorphic type occurrence.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodePolySyntax {
    /// `$$` rather than `$` was written at the binder.
    pub compile_time: bool,
    /// Relationship to the `TypeConstraint` operand, if present.
    pub constraint: Option<CodeTypeConstraint>,
}

/// ABI modifiers retained on a procedure-type header.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CodeProcedureAbi {
    CCall,
    NoContext,
    CppMethod,
}

impl CodeProcedureAbi {
    pub(crate) fn spelling(self) -> &'static str {
        match self {
            Self::CCall => " #c_call",
            Self::NoContext => " #no_context",
            Self::CppMethod => " #cpp_method",
        }
    }

    pub(crate) fn from_directive(directive: DirectiveKind) -> Option<Self> {
        match directive {
            DirectiveKind::CCall => Some(Self::CCall),
            DirectiveKind::NoContext => Some(Self::NoContext),
            DirectiveKind::CPPMethod => Some(Self::CppMethod),
            _ => None,
        }
    }
}

/// The run modifiers retained in syntax, including a combined source spelling.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum CodeRunMode {
    #[default]
    Ordinary,
    Host,
    Stallable,
    /// Both modifiers were written; shared lowering selects stallable.
    HostStallable,
}

/// Run syntax with one owner for public flags and retained modifiers.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct CodeRunSyntax {
    flags: CodeDirectiveRunFlags,
    mode: CodeRunMode,
    assertion_string: Vec<u8>,
}

impl<'de> Deserialize<'de> for CodeRunSyntax {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Wire {
            flags: CodeDirectiveRunFlags,
            mode: CodeRunMode,
            assertion_string: Vec<u8>,
        }

        let wire = Wire::deserialize(deserializer)?;
        if wire.flags.contains(CodeDirectiveRunFlags::STALLABLE) {
            return Err(serde::de::Error::custom(
                "run mode must not be duplicated in syntax flags",
            ));
        }
        Ok(Self {
            flags: wire.flags,
            mode: wire.mode,
            assertion_string: wire.assertion_string,
        })
    }
}

impl CodeRunSyntax {
    /// Construct run syntax; the mode owns the stallable flag.
    pub fn new(mode: CodeRunMode, flags: CodeDirectiveRunFlags, assertion_string: Vec<u8>) -> Self {
        Self {
            flags: flags.difference(CodeDirectiveRunFlags::STALLABLE),
            mode,
            assertion_string,
        }
    }

    /// Written run modifiers; when both are present, lowering selects stallable.
    pub fn mode(&self) -> CodeRunMode {
        self.mode
    }

    /// Public Compiler flags, including the derived stallable bit.
    pub fn flags(&self) -> CodeDirectiveRunFlags {
        if matches!(
            self.mode,
            CodeRunMode::Stallable | CodeRunMode::HostStallable
        ) {
            self.flags | CodeDirectiveRunFlags::STALLABLE
        } else {
            self.flags
        }
    }

    fn set_flags(&mut self, flags: CodeDirectiveRunFlags) {
        let stallable = flags.contains(CodeDirectiveRunFlags::STALLABLE);
        self.flags = flags.difference(CodeDirectiveRunFlags::STALLABLE);
        // The public flags field edits stallability, not the
        // independently retained host spelling, which has no public flag.
        let host = matches!(self.mode, CodeRunMode::Host | CodeRunMode::HostStallable);
        self.mode = match (host, stallable) {
            (false, false) => CodeRunMode::Ordinary,
            (true, false) => CodeRunMode::Host,
            (false, true) => CodeRunMode::Stallable,
            (true, true) => CodeRunMode::HostStallable,
        };
    }
}

/// Location of an aggregate's authored name in its presentation backing.
/// A bare quote exposes the same token through a separate declaration;
/// the aggregate's own source extent then starts *after* that token.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CodeAggregateBinder {
    Member {
        name: TextRange,
        /// The parser-owned aggregate value, excluding the declaration shell.
        value: TextRange,
        /// The leading ABI note slots belong to the value; subsequent slots
        /// belong to the declaration, even when presentation is synthesized.
        value_notes: u32,
    },
    Declaration(TextRange),
}

impl CodeAggregateBinder {
    pub(crate) fn declaration_note(self, role: CodeChildRole) -> bool {
        matches!(self, Self::Member { value_notes, .. }
            if matches!(role, CodeChildRole::StructNote(i) | CodeChildRole::EnumNote(i)
                if i >= value_notes))
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum CodeNodeData {
    #[default]
    None,
    Ident {
        flags: CodeIdentFlags,
        /// The identifier token when the displayed text includes continuations
        /// or a `$` binder prefix. Never interpret trivia or edits as tokens.
        name_token: Option<TextRange>,
    },
    Declaration {
        flags: CodeDeclarationFlags,
        formal: Option<CodeFormalSyntax>,
        /// The authored binder in the node's presentation backing, not the
        /// declaration's full extent. No binder for anonymous or fresh syntax.
        binder_range: Option<TextRange>,
    },
    ProcedureHeader {
        abi: Vec<CodeProcedureAbi>,
        /// Count of prefix ABI directives outside this expression, and where
        /// to spell them. A nonempty range groups bare results before them.
        detached: Option<(usize, TextRange)>,
    },
    TypeInstantiation {
        flags: CodeTypeInstantiationFlags,
        /// Modifiers on this `#type` only. Nested wrappers own their own syntax.
        modifiers: Vec<String>,
        /// The source syntax of a polymorphic type, when present.
        poly: Option<CodePolySyntax>,
    },
    ProcedureCall {
        flags: CodeProcedureCallFlags,
    },
    Block {
        block_type: u32,
    },
    Return {
        flags: CodeReturnFlags,
    },
    Query {
        kind: u32,
    },
    /// Source syntax of an explicit cast or contextual `xx` coercion.
    Cast {
        /// The conversion mode selected in the source syntax.
        mode: jai_parse::CastMode,
        /// Whether the target type comes from context rather than a type operand.
        automatic: bool,
    },
    For {
        flags: CodeForFlags,
        /// The source selected the `#v2` loop form.
        v2: bool,
        /// Written expander selector; lexical binding is retained separately.
        macro_selector: Option<String>,
        macro_expansion_procedure_call: Option<CodeNodeReference>,
    },
    If {
        flags: CodeIfFlags,
        static_flags: CodeStaticIfFlags,
    },
    Struct {
        binder: Option<CodeAggregateBinder>,
        flags: CodeStructFlags,
        /// The source used `interface`; an explicitly selected union flag
        /// takes precedence when rendering the current syntax.
        interface: bool,
    },
    Enum {
        binder: Option<CodeAggregateBinder>,
        flags: CodeEnumFlags,
    },
    Case {
        marked_as_fallthrough: bool,
    },
    DirectiveCode {
        flags: CodeDirectiveCodeFlags,
    },
    DirectiveLocation {
        is_caller_location: bool,
    },
    DirectiveInsert {
        is_internal: bool,
    },
    DirectiveScope {
        scope_type: u32,
    },
    DirectiveRun(CodeRunSyntax),
    DirectivePokeName {
        name: Vec<u8>,
    },
    DirectiveImport {
        name: Vec<u8>,
        flags: CodeDirectiveImportFlags,
        import_type: CodeProvidedImportType,
    },
    DirectiveLoad {
        short_name: Vec<u8>,
        /// Authored `,string` spelling. No bit in the public `load_flags`
        /// field selects it, and no loaded source or authority is implied.
        string_modifier: bool,
        /// Selected loader observations. Editable copies confer no load/source authority.
        fully_pathed_filename: Vec<u8>,
        loaded_string: Vec<u8>,
        flags: i32,
    },
    DirectiveLibrary {
        name: Vec<u8>,
        flags: CodeDirectiveLibraryFlags,
    },
    /// Public wildcard payload. Its scalar is preserved without interpreting it
    /// as an issued declaration, source position or lookup authority.
    DirectiveWildcard {
        index: i32,
    },
    LoopControl {
        control_type: u8,
    },
    Extract {
        index: Option<i64>,
    },
    MakeVarargs {
        element_type: Option<Option<TypeInfoId>>,
        is_for_non_native_calling_convention: Option<bool>,
    },
    DirectiveBake {
        bake_type: u8,
    },
    Assembly,
    ProcedureBody {
        header: Option<CodeNodeReference>,
    },
}

/// The input form requested by an import directive, independent of the selected
/// file/module identity. Discriminants are the canonical Provided_Import_Type ABI.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum CodeProvidedImportType {
    #[default]
    ShortName = 0,
    PathToFile = 1,
    PathToDirectory = 2,
    FullText = 3,
}

impl TryFrom<u64> for CodeProvidedImportType {
    type Error = ();

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::ShortName),
            1 => Ok(Self::PathToFile),
            2 => Ok(Self::PathToDirectory),
            3 => Ok(Self::FullText),
            _ => Err(()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CodeNodeDataValue {
    Integer(u64),
    Signed(i64),
    TypeInfo(Option<TypeInfoId>),
    Bool(bool),
    Text(Vec<u8>),
    NullPointer,
    EmptyList,
}

// Only the ordered spelling owns #type modifiers. The ordinary-memory ABI
// exposes known modifiers as editable bits, not as a second retained copy.
const TYPE_DIRECTIVE_MODIFIER_FLAGS: [(&str, CodeTypeInstantiationFlags); 2] = [
    (
        "distinct",
        CodeTypeInstantiationFlags::TYPE_DIRECTIVE_DISTINCT,
    ),
    ("isa", CodeTypeInstantiationFlags::TYPE_DIRECTIVE_ISA),
];

pub(crate) fn type_directive_modifier_mask() -> CodeTypeInstantiationFlags {
    TYPE_DIRECTIVE_MODIFIER_FLAGS
        .iter()
        .fold(CodeTypeInstantiationFlags::empty(), |mask, (_, bit)| {
            mask | *bit
        })
}

// A plain flag field stores exactly its ABI bits. Spelling-derived flags and
// checked descriptions keep their own rules in `field` and `set_syntax_field`.
macro_rules! plain_flag_fields {
    ($($node:ident : $flags:ty => $field:ident),* $(,)?) => {
        fn plain_flag_field(&self, field: CodeNodeField) -> Option<u64> {
            match (self, field) {
                $((Self::$node { flags, .. }, CodeNodeField::$field) => {
                    Some(u64::from(flags.bits()))
                },)*
                _ => None,
            }
        }

        fn set_plain_flag_field(&mut self, field: CodeNodeField, value: u64) -> Option<()> {
            match (self, field) {
                $((Self::$node { flags, .. }, CodeNodeField::$field) => {
                    *flags = <$flags>::from_bits_retain(value.try_into().ok()?);
                    Some(())
                },)*
                _ => None,
            }
        }
    };
}

impl CodeNodeData {
    plain_flag_fields! {
        Ident: CodeIdentFlags => IdentFlags,
        Declaration: CodeDeclarationFlags => DeclarationFlags,
        ProcedureCall: CodeProcedureCallFlags => ProcedureCallFlags,
        Return: CodeReturnFlags => ReturnFlags,
        For: CodeForFlags => ForFlags,
        If: CodeIfFlags => IfFlags,
        Struct: CodeStructFlags => StructFlags,
        Enum: CodeEnumFlags => EnumFlags,
        DirectiveCode: CodeDirectiveCodeFlags => DirectiveCodeFlags,
        DirectiveImport: CodeDirectiveImportFlags => DirectiveImportFlags,
        DirectiveLibrary: CodeDirectiveLibraryFlags => DirectiveLibraryFlags,
    }

    pub(crate) fn aggregate_binder(&self) -> Option<CodeAggregateBinder> {
        match self {
            Self::Struct { binder, .. } | Self::Enum { binder, .. } => *binder,
            _ => None,
        }
    }

    /// Whether this identifier introduces a polymorphic variable.
    pub fn defines_polymorph(&self) -> bool {
        matches!(self, Self::Ident { flags, .. }
            if flags.contains(CodeIdentFlags::DEFINES_POLYMORPH_VARIABLE))
    }

    /// The canonical ordinary-memory path spelling, when this directive has one.
    /// A nonliteral path expression can leave the spelling empty until selection.
    pub fn directive_path_name(&self) -> Option<&[u8]> {
        match self {
            Self::DirectiveImport { name, .. } | Self::DirectiveLibrary { name, .. } => Some(name),
            Self::DirectiveLoad { short_name, .. } => Some(short_name),
            _ => None,
        }
    }

    /// Apply an authored module modifier, independent of source selection.
    pub(crate) fn apply_module_modifier(&mut self, modifier: &str) -> Option<()> {
        if let Self::DirectiveLoad {
            string_modifier, ..
        } = self
            && modifier == "string"
        {
            *string_modifier = true;
            return Some(());
        }
        let Self::DirectiveImport {
            flags, import_type, ..
        } = self
        else {
            return None;
        };
        match modifier {
            "unshared" => flags.insert(CodeDirectiveImportFlags::UNSHARED),
            "file" => *import_type = CodeProvidedImportType::PathToFile,
            "dir" => *import_type = CodeProvidedImportType::PathToDirectory,
            "string" => *import_type = CodeProvidedImportType::FullText,
            _ => return None,
        }
        Some(())
    }

    pub fn directive_path_name_mut(&mut self) -> Option<&mut Vec<u8>> {
        match self {
            Self::DirectiveImport { name, .. } | Self::DirectiveLibrary { name, .. } => Some(name),
            Self::DirectiveLoad { short_name, .. } => Some(short_name),
            _ => None,
        }
    }

    /// Apply a scalar syntax payload from the canonical record. Type_Info and
    /// selected-expansion fields are semantic descriptions, not syntax authority.
    pub fn set_syntax_field(
        &mut self,
        field: CodeNodeField,
        value: CodeNodeDataValue,
    ) -> Option<()> {
        use CodeNodeDataValue::{Bool, Integer, Signed, Text};
        match (self, field, value) {
            (Self::Block { block_type }, CodeNodeField::BlockType, Integer(value)) => {
                *block_type = u32::try_from(value).ok()?;
            },
            (
                Self::Query { kind },
                CodeNodeField::ExpressionQueryKind | CodeNodeField::TypeQueryKind,
                Integer(value),
            ) => {
                *kind = u32::try_from(value).ok()?;
            },
            (Self::DirectiveRun(syntax), CodeNodeField::DirectiveRunFlags, Integer(value)) => {
                syntax.set_flags(CodeDirectiveRunFlags::from_bits_retain(
                    u32::try_from(value).ok()?,
                ));
            },
            (
                Self::TypeInstantiation {
                    flags, modifiers, ..
                },
                CodeNodeField::TypeInstantiationFlags,
                Integer(value),
            ) => {
                let value =
                    CodeTypeInstantiationFlags::from_bits_retain(u32::try_from(value).ok()?);
                let modifier_mask = type_directive_modifier_mask();
                if !value.contains(CodeTypeInstantiationFlags::TYPE_DIRECTIVE) {
                    if value.intersects(modifier_mask) {
                        return None;
                    }
                    modifiers.clear();
                } else {
                    for (name, bit) in TYPE_DIRECTIVE_MODIFIER_FLAGS {
                        if !value.contains(bit) {
                            modifiers.retain(|modifier| modifier != name);
                        } else if !modifiers.iter().any(|modifier| modifier == name) {
                            modifiers.push(name.into());
                        }
                    }
                }
                *flags = value.difference(modifier_mask);
            },
            (
                Self::Case {
                    marked_as_fallthrough,
                },
                CodeNodeField::CaseFallthrough,
                Bool(value),
            ) => {
                *marked_as_fallthrough = value;
            },
            (
                Self::DirectiveLocation { is_caller_location },
                CodeNodeField::DirectiveLocationCaller,
                Bool(value),
            ) => {
                *is_caller_location = value;
            },
            (
                Self::DirectiveScope { scope_type },
                CodeNodeField::DirectiveScopeType,
                Integer(value),
            ) => {
                *scope_type = u32::try_from(value).ok()?;
            },
            (
                Self::DirectiveRun(syntax),
                CodeNodeField::DirectiveRunAssertionString,
                Text(value),
            ) => {
                syntax.assertion_string = value;
            },
            (Self::DirectivePokeName { name }, CodeNodeField::DirectiveName, Text(value)) => {
                *name = value;
            },
            (
                Self::DirectiveImport { name, .. },
                CodeNodeField::DirectiveImportName,
                Text(value),
            )
            | (
                Self::DirectiveLibrary { name, .. },
                CodeNodeField::DirectiveLibraryName,
                Text(value),
            ) => {
                *name = value;
            },
            (
                Self::DirectiveLoad { short_name, .. },
                CodeNodeField::DirectiveLoadShortName,
                Text(value),
            ) => {
                *short_name = value;
            },
            (
                Self::DirectiveImport { import_type, .. },
                CodeNodeField::DirectiveImportType,
                Integer(value),
            ) => {
                *import_type = CodeProvidedImportType::try_from(value).ok()?;
            },
            (
                Self::DirectiveLoad { flags, .. },
                CodeNodeField::DirectiveLoadFlags,
                Signed(value),
            ) => {
                *flags = i32::try_from(value).ok()?;
            },
            (
                Self::DirectiveWildcard { index },
                CodeNodeField::DirectiveWildcardIndex,
                Signed(value),
            ) => {
                *index = i32::try_from(value).ok()?;
            },
            (
                Self::DirectiveBake { bake_type },
                CodeNodeField::DirectiveBakeType,
                Integer(value),
            ) => {
                *bake_type = u8::try_from(value).ok()?;
            },
            (
                Self::LoopControl { control_type },
                CodeNodeField::LoopControlType,
                Integer(value),
            ) => {
                *control_type = u8::try_from(value).ok()?;
            },
            (Self::Extract { index }, CodeNodeField::ExtractIndex, Signed(value)) => {
                *index = Some(value);
            },
            (node, field, Integer(value)) => return node.set_plain_flag_field(field, value),
            _ => return None,
        }
        Some(())
    }

    /// Reflection roots carried by kind-specific node metadata.
    pub fn referenced_type_infos(&self) -> impl Iterator<Item = TypeInfoId> {
        match self {
            Self::MakeVarargs { element_type, .. } => element_type.flatten(),
            _ => None,
        }
        .into_iter()
    }

    pub fn for_kind(kind: &CodeNodeKind) -> Self {
        match kind {
            CodeNodeKind::Ident => Self::Ident {
                flags: CodeIdentFlags::empty(),
                name_token: None,
            },
            CodeNodeKind::Declaration => Self::Declaration {
                flags: CodeDeclarationFlags::default(),
                formal: None,
                binder_range: None,
            },
            CodeNodeKind::ProcedureHeader => Self::ProcedureHeader {
                abi: Vec::new(),
                detached: None,
            },
            CodeNodeKind::TypeInstantiation => Self::TypeInstantiation {
                flags: CodeTypeInstantiationFlags::default(),
                modifiers: Vec::new(),
                poly: None,
            },
            CodeNodeKind::ProcedureCall => Self::ProcedureCall {
                flags: CodeProcedureCallFlags::empty(),
            },
            CodeNodeKind::Block => Self::Block {
                block_type: crate::code_node_data_flags::BLOCK_TYPE_IMPERATIVE,
            },
            CodeNodeKind::Return => Self::Return {
                flags: CodeReturnFlags::empty(),
            },
            CodeNodeKind::ExpressionQuery | CodeNodeKind::TypeQuery => Self::Query { kind: 0 },
            CodeNodeKind::Cast => Self::Cast {
                mode: jai_parse::CastMode::Checked,
                automatic: false,
            },
            CodeNodeKind::For => Self::For {
                flags: CodeForFlags::default(),
                v2: false,
                macro_selector: None,
                macro_expansion_procedure_call: None,
            },
            CodeNodeKind::If => Self::If {
                flags: CodeIfFlags::default(),
                static_flags: CodeStaticIfFlags::empty(),
            },
            CodeNodeKind::Struct => Self::Struct {
                binder: None,
                flags: CodeStructFlags::empty(),
                interface: false,
            },
            CodeNodeKind::Enum => Self::Enum {
                binder: None,
                flags: CodeEnumFlags::empty(),
            },
            CodeNodeKind::Case => Self::Case {
                marked_as_fallthrough: false,
            },
            CodeNodeKind::ProcedureBody => Self::ProcedureBody { header: None },
            CodeNodeKind::Directive(kind) => Self::for_directive(*kind, false),
            CodeNodeKind::Break => Self::LoopControl { control_type: 0 },
            CodeNodeKind::Continue => Self::LoopControl { control_type: 1 },
            CodeNodeKind::Remove => Self::LoopControl { control_type: 2 },
            CodeNodeKind::Assembly => Self::Assembly,
            CodeNodeKind::Extract => Self::Extract { index: None },
            CodeNodeKind::MakeVarargs => Self::MakeVarargs {
                element_type: None,
                is_for_non_native_calling_convention: None,
            },
            _ => Self::None,
        }
    }

    pub fn for_directive(kind: jai_parse::DirectiveKind, null_code: bool) -> Self {
        match kind {
            jai_parse::DirectiveKind::If | jai_parse::DirectiveKind::Ifx => Self::If {
                flags: if kind == jai_parse::DirectiveKind::Ifx {
                    CodeIfFlags::IS_IFX
                } else {
                    CodeIfFlags::default()
                },
                static_flags: CodeStaticIfFlags::empty(),
            },
            jai_parse::DirectiveKind::Code => Self::DirectiveCode {
                flags: if null_code {
                    CodeDirectiveCodeFlags::NULL
                } else {
                    CodeDirectiveCodeFlags::empty()
                },
            },
            jai_parse::DirectiveKind::CallerLocation | jai_parse::DirectiveKind::Location => {
                Self::DirectiveLocation {
                    is_caller_location: kind == jai_parse::DirectiveKind::CallerLocation,
                }
            },
            jai_parse::DirectiveKind::Insert => Self::DirectiveInsert { is_internal: false },
            jai_parse::DirectiveKind::ScopeExport => Self::DirectiveScope {
                scope_type: crate::code_node_data_flags::DIRECTIVE_SCOPE_TYPE_EXPORT,
            },
            jai_parse::DirectiveKind::ScopeFile => Self::DirectiveScope {
                scope_type: crate::code_node_data_flags::DIRECTIVE_SCOPE_TYPE_FILE,
            },
            jai_parse::DirectiveKind::ScopeModule => Self::DirectiveScope {
                scope_type: crate::code_node_data_flags::DIRECTIVE_SCOPE_TYPE_INTERNAL,
            },
            // Both directives retain the execution mode selected by
            // their shared run lowering, independently of their public tag.
            jai_parse::DirectiveKind::Run | jai_parse::DirectiveKind::RunAndInsert => {
                Self::DirectiveRun(CodeRunSyntax::default())
            },
            jai_parse::DirectiveKind::PokeName => Self::DirectivePokeName { name: Vec::new() },
            jai_parse::DirectiveKind::Import => Self::DirectiveImport {
                name: Vec::new(),
                flags: CodeDirectiveImportFlags::empty(),
                import_type: CodeProvidedImportType::ShortName,
            },
            jai_parse::DirectiveKind::Load => Self::DirectiveLoad {
                short_name: Vec::new(),
                string_modifier: false,
                fully_pathed_filename: Vec::new(),
                loaded_string: Vec::new(),
                flags: 0,
            },
            jai_parse::DirectiveKind::Library
            | jai_parse::DirectiveKind::ForeignLibrary
            | jai_parse::DirectiveKind::ForeignSystemLibrary => Self::DirectiveLibrary {
                name: Vec::new(),
                flags: if kind == jai_parse::DirectiveKind::ForeignSystemLibrary {
                    CodeDirectiveLibraryFlags::IS_SYSTEM_LIBRARY
                } else {
                    CodeDirectiveLibraryFlags::empty()
                },
            },
            jai_parse::DirectiveKind::Placeholder => Self::DirectiveWildcard { index: 0 },
            jai_parse::DirectiveKind::BakeArguments | jai_parse::DirectiveKind::BakeConstants => {
                Self::DirectiveBake {
                    bake_type: if kind == jai_parse::DirectiveKind::BakeArguments {
                        1
                    } else {
                        0
                    },
                }
            },
            jai_parse::DirectiveKind::DynamicSpecialize => Self::DirectiveBake { bake_type: 2 },
            _ => Self::None,
        }
    }

    pub fn field(&self, field: CodeNodeField) -> Option<CodeNodeDataValue> {
        use CodeNodeDataValue::{Bool, Integer};

        match (self, field) {
            (Self::Block { block_type }, CodeNodeField::BlockType) => {
                Some(Integer(u64::from(*block_type)))
            },
            (
                Self::Query { kind },
                CodeNodeField::ExpressionQueryKind | CodeNodeField::TypeQueryKind,
            ) => Some(Integer(u64::from(*kind))),
            (Self::DirectiveImport { name, .. }, CodeNodeField::DirectiveImportName)
            | (Self::DirectiveLibrary { name, .. }, CodeNodeField::DirectiveLibraryName) => {
                Some(CodeNodeDataValue::Text(name.clone()))
            },
            (Self::DirectiveImport { import_type, .. }, CodeNodeField::DirectiveImportType) => {
                Some(Integer(*import_type as u64))
            },
            (
                Self::TypeInstantiation {
                    flags, modifiers, ..
                },
                CodeNodeField::TypeInstantiationFlags,
            ) => {
                let mut value = *flags;
                for (name, bit) in TYPE_DIRECTIVE_MODIFIER_FLAGS {
                    if modifiers.iter().any(|modifier| modifier == name) {
                        value.insert(bit);
                    }
                }
                Some(Integer(u64::from(value.bits())))
            },
            (Self::DirectiveLoad { short_name, .. }, CodeNodeField::DirectiveLoadShortName) => {
                Some(CodeNodeDataValue::Text(short_name.clone()))
            },
            (
                Self::DirectiveLoad {
                    fully_pathed_filename,
                    ..
                },
                CodeNodeField::DirectiveLoadFilename,
            ) => Some(CodeNodeDataValue::Text(fully_pathed_filename.clone())),
            (Self::DirectiveLoad { loaded_string, .. }, CodeNodeField::DirectiveLoadText) => {
                Some(CodeNodeDataValue::Text(loaded_string.clone()))
            },
            (Self::DirectiveLoad { flags, .. }, CodeNodeField::DirectiveLoadFlags) => {
                Some(CodeNodeDataValue::Signed(i64::from(*flags)))
            },
            (Self::DirectiveWildcard { index }, CodeNodeField::DirectiveWildcardIndex) => {
                Some(CodeNodeDataValue::Signed(i64::from(*index)))
            },
            (Self::If { static_flags, .. }, CodeNodeField::StaticIfFlags) => {
                Some(Integer(u64::from(static_flags.bits())))
            },
            (
                Self::Case {
                    marked_as_fallthrough,
                },
                CodeNodeField::CaseFallthrough,
            ) => Some(Bool(*marked_as_fallthrough)),
            (
                Self::DirectiveLocation { is_caller_location },
                CodeNodeField::DirectiveLocationCaller,
            ) => Some(Bool(*is_caller_location)),
            (Self::DirectiveInsert { is_internal }, CodeNodeField::DirectiveInsertInternal) => {
                Some(Bool(*is_internal))
            },
            (Self::DirectiveScope { scope_type }, CodeNodeField::DirectiveScopeType) => {
                Some(Integer(u64::from(*scope_type)))
            },
            (Self::DirectiveRun(syntax), CodeNodeField::DirectiveRunFlags) => {
                Some(Integer(u64::from(syntax.flags().bits())))
            },
            (Self::DirectiveRun(syntax), CodeNodeField::DirectiveRunAssertionString) => {
                Some(CodeNodeDataValue::Text(syntax.assertion_string.clone()))
            },
            (Self::DirectivePokeName { name }, CodeNodeField::DirectiveName) => {
                Some(CodeNodeDataValue::Text(name.clone()))
            },
            (Self::DirectiveBake { bake_type }, CodeNodeField::DirectiveBakeType) => {
                Some(Integer(u64::from(*bake_type)))
            },
            (Self::LoopControl { control_type }, CodeNodeField::LoopControlType) => {
                Some(Integer(u64::from(*control_type)))
            },
            (Self::Extract { index: Some(index) }, CodeNodeField::ExtractIndex) => {
                Some(CodeNodeDataValue::Signed(*index))
            },
            (Self::MakeVarargs { element_type, .. }, CodeNodeField::MakeVarargsElementType) => {
                Some(CodeNodeDataValue::TypeInfo(element_type.flatten()))
            },
            (
                Self::MakeVarargs {
                    is_for_non_native_calling_convention: value,
                    ..
                },
                CodeNodeField::MakeVarargsNonNative,
            ) => Some(Bool(value.unwrap_or(false))),
            (Self::Assembly, CodeNodeField::AssemblyB1) => Some(CodeNodeDataValue::NullPointer),
            (Self::Assembly, CodeNodeField::AssemblyB2 | CodeNodeField::AssemblyB3) => {
                Some(CodeNodeDataValue::EmptyList)
            },
            _ => self.plain_flag_field(field).map(Integer),
        }
    }

    pub fn reference(&self, field: CodeNodeReferenceField) -> Option<CodeNodeReference> {
        match (self, field) {
            (
                Self::For {
                    macro_expansion_procedure_call,
                    ..
                },
                CodeNodeReferenceField::ForMacroExpansionProcedureCall,
            ) => *macro_expansion_procedure_call,
            (Self::ProcedureBody { header }, CodeNodeReferenceField::ProcedureBodyHeader) => {
                *header
            },
            _ => None,
        }
    }

    /// Set a grammatical non-owning link. Selected semantic descriptions are
    /// deliberately excluded from ordinary syntax capture.
    pub fn set_syntax_reference(
        &mut self,
        field: CodeNodeReferenceField,
        value: Option<CodeNodeReference>,
    ) -> Option<()> {
        match (self, field) {
            (Self::ProcedureBody { header }, CodeNodeReferenceField::ProcedureBodyHeader) => {
                *header = value;
                Some(())
            },
            _ => None,
        }
    }

    pub(crate) fn graph_reference(&self) -> Option<CodeNodeReference> {
        match self {
            Self::For {
                macro_expansion_procedure_call,
                ..
            } => *macro_expansion_procedure_call,
            Self::ProcedureBody { header } => *header,
            _ => None,
        }
    }

    /// Remap non-owning graph links without traversing them as syntax children.
    pub fn remap_references<E>(
        &mut self,
        mut remap: impl FnMut(CodeNodeReference) -> Result<CodeNodeReference, E>,
    ) -> Result<(), E> {
        let reference = match self {
            Self::For {
                macro_expansion_procedure_call,
                ..
            } => macro_expansion_procedure_call,
            Self::ProcedureBody { header } => header,
            _ => return Ok(()),
        };
        *reference = reference.map(&mut remap).transpose()?;
        Ok(())
    }

    /// Compare syntax payloads independently of checked descriptions and links.
    pub fn syntax_differs(&self, other: &Self) -> bool {
        self.directive_path_name() != other.directive_path_name()
            || matches!((self, other), (Self::DirectiveLoad { flags: a, .. }, Self::DirectiveLoad { flags: b, .. }) if a != b)
            || self.requires_new_spelling(other)
    }

    /// After path reconciliation a new name already has its own child.
    /// Import modifiers affect the surrounding spelling. `load_flags` has
    /// no public mapping to syntax; changing it invalidates descriptions
    /// but must not erase a retained `#load,string` prefix.
    pub fn requires_new_spelling(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::For {
                    flags: a,
                    v2: a_v2,
                    macro_selector: a_selector,
                    ..
                },
                Self::For {
                    flags: b,
                    v2: b_v2,
                    macro_selector: b_selector,
                    ..
                },
            ) => a != b || a_v2 != b_v2 || a_selector != b_selector,
            // The tag records a block's role but does not choose its delimiters
            // or change which syntax the parent edge admits.
            (Self::Block { .. }, Self::Block { .. }) => false,
            (Self::ProcedureBody { .. }, Self::ProcedureBody { .. }) => false,
            (Self::If { flags: a, .. }, Self::If { flags: b, .. }) => a != b,
            (Self::DirectiveInsert { .. }, Self::DirectiveInsert { .. }) => false,
            (Self::MakeVarargs { .. }, Self::MakeVarargs { .. }) => false,
            (
                Self::DirectiveImport {
                    flags: a,
                    import_type: t,
                    ..
                },
                Self::DirectiveImport {
                    flags: b,
                    import_type: u,
                    ..
                },
            ) => a != b || t != u,
            (
                Self::DirectiveLoad {
                    string_modifier: a, ..
                },
                Self::DirectiveLoad {
                    string_modifier: b, ..
                },
            ) => a != b,
            (Self::DirectiveLibrary { flags: a, .. }, Self::DirectiveLibrary { flags: b, .. }) => {
                a != b
            },
            // The renderer handles `..` outside the element. Toggling it
            // must not synthesize the element and lose its source trivia.
            (
                Self::TypeInstantiation {
                    flags: a,
                    modifiers: am,
                    poly: ap,
                },
                Self::TypeInstantiation {
                    flags: b,
                    modifiers: bm,
                    poly: bp,
                },
            ) => {
                a.difference(CodeTypeInstantiationFlags::VARARGS)
                    != b.difference(CodeTypeInstantiationFlags::VARARGS)
                    || am != bm
                    || ap != bp
            },
            _ => self != other,
        }
    }

    /// Recover syntax aliases that share a public kind tag from their actual
    /// syntax discriminators. Checked references and type metadata play no role.
    pub fn syntax_kind(&self, kind: &CodeNodeKind) -> Option<CodeNodeKind> {
        use jai_parse::DirectiveKind;
        Some(match self {
            Self::LoopControl { control_type } => match control_type {
                0 => CodeNodeKind::Break,
                1 => CodeNodeKind::Continue,
                2 => CodeNodeKind::Remove,
                _ => return None,
            },
            Self::DirectiveLocation { is_caller_location } => {
                CodeNodeKind::Directive(if *is_caller_location {
                    DirectiveKind::CallerLocation
                } else {
                    DirectiveKind::Location
                })
            },
            Self::DirectiveScope { scope_type } => CodeNodeKind::Directive(match *scope_type {
                crate::code_node_data_flags::DIRECTIVE_SCOPE_TYPE_EXPORT => {
                    DirectiveKind::ScopeExport
                },
                crate::code_node_data_flags::DIRECTIVE_SCOPE_TYPE_FILE => DirectiveKind::ScopeFile,
                crate::code_node_data_flags::DIRECTIVE_SCOPE_TYPE_INTERNAL => {
                    DirectiveKind::ScopeModule
                },
                _ => return None,
            }),
            Self::DirectiveBake { bake_type } => CodeNodeKind::Directive(match bake_type {
                0 => DirectiveKind::BakeConstants,
                1 => DirectiveKind::BakeArguments,
                2 => DirectiveKind::DynamicSpecialize,
                _ => return None,
            }),
            // The public system-library flag selects the corresponding
            // source directive; availability descriptions never bypass loading.
            Self::DirectiveLibrary { flags, .. }
                if flags.contains(CodeDirectiveLibraryFlags::IS_SYSTEM_LIBRARY) =>
            {
                CodeNodeKind::Directive(DirectiveKind::ForeignSystemLibrary)
            },
            Self::DirectiveLibrary { .. }
                if *kind == CodeNodeKind::Directive(DirectiveKind::ForeignSystemLibrary) =>
            {
                CodeNodeKind::Directive(DirectiveKind::ForeignLibrary)
            },
            _ => kind.clone(),
        })
    }

    pub(crate) fn remap_local_references(
        &mut self,
        remap: &std::collections::BTreeMap<CodeNodeId, CodeNodeId>,
    ) {
        let remap_reference = |reference: &mut Option<CodeNodeReference>| {
            if let Some(CodeNodeReference::Local(node)) = reference {
                *reference = remap.get(node).copied().map(CodeNodeReference::Local);
            }
        };
        match self {
            Self::For {
                macro_expansion_procedure_call,
                ..
            } => remap_reference(macro_expansion_procedure_call),
            Self::ProcedureBody { header } => remap_reference(header),
            _ => {},
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodeSource {
    /// Diagnostic source domain; lexical authority belongs to the retained
    /// source-use and capture products.
    pub owner: jai_base::SourceOwnerIdentity<UnitId>,
    /// Source provenance retained for diagnostics, spans, and line mapping.
    pub file: FileId,
    pub range: TextRange,
    pub origin: Option<SourceOrigin>,
}

/// The public node kind is intentionally syntax-shaped. Semantic meaning stays in HIR/Sema;
/// fields that cannot yet be represented by the active schema use `Extension` and retain their
/// source text rather than silently disappearing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CodeNodeKind {
    Declaration,
    Ident,
    ProcedureHeader,
    ProcedureBody,
    ProcedureCall,
    BinaryOperator,
    UnaryOperator,
    Literal,
    Struct,
    Enum,
    Type,
    TypeInstantiation,
    CompoundDeclaration,
    ExpressionQuery,
    TypeQuery,
    Block,
    Context,
    PushContext,
    Line,
    Note,
    If,
    Case,
    While,
    For,
    Return,
    Break,
    Continue,
    Remove,
    ResolvedOverload,
    Defer,
    Using,
    Extract,
    MakeVarargs,
    Subscript,
    Cast,
    Aggregate,
    Directive(DirectiveKind),
    Assembly,
    Placeholder,
    Extension { tag: String },
}

include!("../generated/code_node_kind.rs");

/// The syntax field that owns an edge in a CodeTree.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum CodeChildRole {
    CompoundAssignment,
    CompoundProperties,
    TypeValuedExpression,
    TypeOfLambda,
    TypePointerTo,
    TypeArrayElementType,
    TypeArrayDimension,
    /// Constraint operand of an admitted polymorphic type.
    TypeConstraint,
    StructLiteralTypeExpression,
    StructLiteralArgument(u32),
    ArrayLiteralElementType,
    ArrayLiteralAlignment,
    ArrayLiteralMember(u32),
    DeclarationType,
    /// A formal's retained type constraint.
    DeclarationConstraint,
    DeclarationExpression,
    DeclarationAlignment,
    DeclarationValue(u32),
    DeclarationNote(u32),
    BinaryLeft,
    BinaryRight,
    BinaryOperand(u32),
    UnarySubexpression,
    LineExpression,
    CallProcedureExpression,
    CallArgumentName(u32),
    CallArgumentExpression(u32),
    CallContextModification,
    CallExpansionBlock,
    ExtractFrom,
    CastTargetType,
    CastExpression,
    AggregateElement(u32),
    BlockMember(u32),
    BlockStatement(u32),
    IfCondition,
    IfThenBlock,
    IfElseBlock,
    CaseCondition,
    CaseThenBlock,
    WhileCondition,
    WhileBlock,
    /// Explicitly declared value iterator.
    ForValueDeclaration,
    /// Explicitly declared index iterator.
    ForIndexDeclaration,
    /// Effective value iterator identifier, including the implicit default.
    ForValueIdentifier,
    /// Effective index iterator identifier, including the implicit default.
    ForIndexIdentifier,
    ForPointerCondition,
    ForReverseCondition,
    ForIterationLeft,
    ForIterationRight,
    ForBlock,
    ReturnArgumentName(u32),
    ReturnArgumentExpression(u32),
    LoopControlTarget,
    DeferBlock,
    UsingExpression,
    UsingFilter(u32),
    ProcedureParameter(u32),
    ProcedureReturn(u32),
    ProcedureHeaderNote(u32),
    ProcedureHeaderBody,
    ProcedureHeaderConstantsBlock,
    ProcedureHeaderModifyDirective(u32),
    ProcedureHeaderModifyBlock,
    ProcedureBodyBlock,
    StructParameter(u32),
    StructParameterBlock(u32),
    StructArgumentsBlock,
    StructConstantsBlock,
    StructModifyDirective(u32),
    StructDeclarationBlock,
    StructMember(u32),
    StructNote(u32),
    EnumBackingType,
    EnumMemberBlock,
    EnumMember(u32),
    EnumNote(u32),
    NotePayload,
    DirectiveExpression,
    DirectiveConditionalCondition,
    DirectiveConditionalBody,
    DirectiveConditionalElse,
    DirectiveProcedure,
    DirectiveBlock,
    DirectivePathExpression(u32),
    DirectiveInsertExpression(u32),
    DirectiveInsertExpansion,
    DirectiveInsertScopeRedirection,
    DirectiveInsertBreakReplacement,
    DirectiveInsertContinueReplacement,
    DirectiveInsertRemoveReplacement,
    DirectiveExistsQueryExpression,
    DirectiveExistsSyncExpression,
    DirectiveModuleParameters,
    DirectiveProgramParameters,
    DirectiveCommonCode,
    DirectivePokeModule,
    DirectivePokeValue,
    DirectiveAddContextExpression,
    DirectiveOverlayTarget,
    DirectiveOverlayDeclarationOrUsing,
    DirectiveProcedureNameArgument,
    DirectiveAssembly,
    DirectiveAssertArgument(u32),
    PushContextValue,
    PushContextBlock,
    ResolvedOverloadResult,
    ResolvedOverloadSource,
    MakeVarargsExpression(u32),
    TypeQueryOperand,
    ExpressionQueryOperand,
    ExtensionOperand(u32),
    /// Type occurrence immediately inside a `#type` wrapper.
    TypeDirectiveTarget,
}

impl CodeChildRole {
    /// Select an occurrence in this indexed syntax family. Scalar roles have
    /// no indexed form.
    pub fn with_index(self, index: u32) -> Option<Self> {
        use CodeChildRole::*;
        Some(match self {
            StructLiteralArgument(_) => StructLiteralArgument(index),
            ArrayLiteralMember(_) => ArrayLiteralMember(index),
            DeclarationValue(_) => DeclarationValue(index),
            DeclarationNote(_) => DeclarationNote(index),
            BinaryOperand(_) => BinaryOperand(index),
            CallArgumentName(_) => CallArgumentName(index),
            CallArgumentExpression(_) => CallArgumentExpression(index),
            AggregateElement(_) => AggregateElement(index),
            BlockMember(_) => BlockMember(index),
            BlockStatement(_) => BlockStatement(index),
            ReturnArgumentName(_) => ReturnArgumentName(index),
            ReturnArgumentExpression(_) => ReturnArgumentExpression(index),
            UsingFilter(_) => UsingFilter(index),
            ProcedureParameter(_) => ProcedureParameter(index),
            ProcedureReturn(_) => ProcedureReturn(index),
            ProcedureHeaderNote(_) => ProcedureHeaderNote(index),
            ProcedureHeaderModifyDirective(_) => ProcedureHeaderModifyDirective(index),
            StructParameter(_) => StructParameter(index),
            StructParameterBlock(_) => StructParameterBlock(index),
            StructModifyDirective(_) => StructModifyDirective(index),
            StructMember(_) => StructMember(index),
            StructNote(_) => StructNote(index),
            EnumMember(_) => EnumMember(index),
            EnumNote(_) => EnumNote(index),
            DirectivePathExpression(_) => DirectivePathExpression(index),
            DirectiveInsertExpression(_) => DirectiveInsertExpression(index),
            DirectiveAssertArgument(_) => DirectiveAssertArgument(index),
            MakeVarargsExpression(_) => MakeVarargsExpression(index),
            ExtensionOperand(_) => ExtensionOperand(index),
            _ => return None,
        })
    }

    pub fn order_key(self) -> (u16, u32, u8) {
        use CodeChildRole::*;

        match self {
            TypeDirectiveTarget | TypeValuedExpression | TypeOfLambda | TypePointerTo
            | TypeArrayDimension => (0, 0, 0),
            TypeArrayElementType | TypeConstraint => (1, 0, 0),
            StructLiteralTypeExpression | ArrayLiteralElementType | EnumBackingType => (0, 0, 0),
            StructLiteralArgument(index) => (1, index, 0),
            ArrayLiteralAlignment => (1, 0, 0),
            ArrayLiteralMember(index) => (2, index, 0),
            CompoundAssignment => (0, 0, 0),
            CompoundProperties => (1, 0, 0),
            DeclarationType => (0, 0, 0),
            DeclarationExpression => (1, 0, 0),
            DeclarationValue(index) => (1, index.saturating_add(1), 0),
            DeclarationConstraint => (2, 0, 0),
            DeclarationAlignment => (3, 0, 0),
            DeclarationNote(index) => (3, index, 0),
            BinaryLeft
            | UnarySubexpression
            | LineExpression
            | ExtractFrom
            | CastTargetType
            | IfCondition
            | CaseCondition
            | WhileCondition
            | UsingExpression
            | LoopControlTarget
            | DeferBlock
            | DirectiveExpression
            | DirectiveProcedure
            | DirectiveBlock
            | DirectiveExistsQueryExpression
            | DirectiveModuleParameters
            | DirectivePokeModule
            | DirectiveAddContextExpression
            | DirectiveOverlayTarget
            | DirectiveProcedureNameArgument
            | DirectiveAssembly
            | PushContextValue
            | ResolvedOverloadResult
            | TypeQueryOperand
            | ExpressionQueryOperand
            | NotePayload
            | StructDeclarationBlock
            | EnumMemberBlock
            | ProcedureBodyBlock => (0, 0, 0),
            BinaryRight
            | ResolvedOverloadSource
            | CastExpression
            | IfThenBlock
            | CaseThenBlock
            | WhileBlock
            | DirectiveConditionalBody
            | DirectivePokeValue
            | DirectiveOverlayDeclarationOrUsing
            | PushContextBlock => (1, 0, 0),
            BinaryOperand(index)
            | AggregateElement(index)
            | ExtensionOperand(index)
            | MakeVarargsExpression(index) => (0, index, 0),
            BlockMember(index) => (0, index, 0),
            BlockStatement(index) => (1, index, 0),
            CallProcedureExpression => (0, 0, 0),
            CallArgumentName(index) => (1, index, 0),
            CallArgumentExpression(index) => (1, index, 1),
            CallContextModification => (2, 0, 0),
            UsingFilter(index) => (1, index, 0),
            CallExpansionBlock => (3, 0, 0),
            IfElseBlock => (2, 0, 0),
            DirectiveConditionalCondition => (0, 0, 0),
            DirectiveConditionalElse => (2, 0, 0),
            DirectiveInsertExpression(index) => (0, index, 0),
            DirectivePathExpression(index) => (0, index, 0),
            DirectiveInsertScopeRedirection => (1, 0, 0),
            DirectiveInsertBreakReplacement => (2, 0, 0),
            DirectiveInsertContinueReplacement => (3, 0, 0),
            DirectiveInsertRemoveReplacement => (4, 0, 0),
            DirectiveInsertExpansion => (5, 0, 0),
            DirectiveExistsSyncExpression => (1, 0, 0),
            DirectiveProgramParameters => (1, 0, 0),
            DirectiveCommonCode => (2, 0, 0),
            ForValueDeclaration => (0, 0, 0),
            ForIndexDeclaration => (0, 1, 0),
            ForValueIdentifier => (0, 2, 0),
            ForIndexIdentifier => (0, 3, 0),
            ForPointerCondition => (1, 0, 0),
            ForReverseCondition => (1, 1, 0),
            ForIterationLeft => (2, 0, 0),
            ForIterationRight => (2, 1, 0),
            ForBlock => (3, 0, 0),
            ReturnArgumentName(index) => (0, index, 0),
            ReturnArgumentExpression(index) => (0, index, 1),
            ProcedureParameter(index) => (0, index, 0),
            ProcedureReturn(index) => (1, index, 0),
            ProcedureHeaderNote(index) => (2, index, 0),
            ProcedureHeaderBody => (3, 0, 0),
            ProcedureHeaderModifyBlock => (2, 0, 1),
            ProcedureHeaderConstantsBlock => (2, 1, 0),
            ProcedureHeaderModifyDirective(index) => (2, index.saturating_add(2), 0),
            DirectiveAssertArgument(index) => (0, index, 0),
            StructParameterBlock(index) => (0, index, 0),
            StructParameter(index) => (0, index, 1),
            StructArgumentsBlock => (1, 0, 0),
            StructConstantsBlock => (1, 1, 0),
            StructModifyDirective(index) => (1, index.saturating_add(2), 0),
            StructMember(index) => (2, index, 0),
            StructNote(index) | EnumNote(index) => (3, index, 0),
            EnumMember(index) => (2, index, 0),
        }
    }

    pub fn valid_for(self, kind: &CodeNodeKind) -> bool {
        use CodeChildRole::*;
        use CodeNodeKind::*;

        match self {
            TypeDirectiveTarget | TypeValuedExpression | TypeOfLambda | TypePointerTo
            | TypeArrayElementType | TypeConstraint | TypeArrayDimension => {
                matches!(kind, TypeInstantiation)
            },
            StructLiteralTypeExpression
            | StructLiteralArgument(_)
            | ArrayLiteralElementType
            | ArrayLiteralAlignment
            | ArrayLiteralMember(_) => matches!(kind, Literal),
            CompoundAssignment | CompoundProperties => matches!(kind, CompoundDeclaration),
            DeclarationAlignment | DeclarationNote(_) => {
                matches!(kind, Declaration | CompoundDeclaration)
            },
            DeclarationType
            | DeclarationConstraint
            | DeclarationExpression
            | DeclarationValue(_) => {
                matches!(kind, Declaration)
            },
            BinaryLeft | BinaryRight | BinaryOperand(_) => {
                matches!(kind, BinaryOperator | Subscript)
            },
            UnarySubexpression => matches!(kind, UnaryOperator),
            LineExpression => matches!(kind, Line),
            CallProcedureExpression
            | CallArgumentName(_)
            | CallArgumentExpression(_)
            | CallContextModification
            | CallExpansionBlock => matches!(kind, ProcedureCall),
            ExtractFrom => matches!(kind, Extract),
            ResolvedOverloadResult | ResolvedOverloadSource => {
                matches!(kind, ResolvedOverload)
            },
            MakeVarargsExpression(_) => matches!(kind, MakeVarargs),
            CastTargetType | CastExpression => matches!(kind, Cast),
            AggregateElement(_) => matches!(kind, Aggregate | Literal),
            BlockMember(_) | BlockStatement(_) => matches!(kind, Block),
            IfCondition | IfThenBlock | IfElseBlock => matches!(kind, If),
            CaseCondition | CaseThenBlock => matches!(kind, Case),
            WhileCondition | WhileBlock => matches!(kind, While),
            ForValueDeclaration | ForIndexDeclaration | ForValueIdentifier | ForIndexIdentifier
            | ForPointerCondition | ForReverseCondition | ForIterationLeft | ForIterationRight
            | ForBlock => matches!(kind, For),
            ReturnArgumentName(_) | ReturnArgumentExpression(_) => matches!(kind, Return),
            LoopControlTarget => matches!(kind, Break | Continue | Remove),
            DeferBlock => matches!(kind, Defer),
            UsingExpression | UsingFilter(_) => matches!(kind, Using),
            ProcedureParameter(_)
            | ProcedureReturn(_)
            | ProcedureHeaderNote(_)
            | ProcedureHeaderBody
            | ProcedureHeaderConstantsBlock
            | ProcedureHeaderModifyDirective(_) => matches!(kind, ProcedureHeader),
            ProcedureBodyBlock => matches!(kind, ProcedureBody),
            ProcedureHeaderModifyBlock => matches!(kind, ProcedureHeader),
            StructParameter(_)
            | StructParameterBlock(_)
            | StructArgumentsBlock
            | StructConstantsBlock
            | StructModifyDirective(_)
            | StructDeclarationBlock
            | StructMember(_)
            | StructNote(_) => matches!(kind, Struct),
            EnumBackingType | EnumMemberBlock | EnumMember(_) | EnumNote(_) => {
                matches!(kind, Enum)
            },
            NotePayload => matches!(kind, Note),
            DirectiveExpression => matches!(kind, Directive(_)),
            DirectiveConditionalCondition | DirectiveConditionalBody | DirectiveConditionalElse => {
                matches!(
                    kind,
                    Directive(jai_parse::DirectiveKind::If | jai_parse::DirectiveKind::Ifx)
                )
            },
            DirectiveProcedure => matches!(
                kind,
                Directive(jai_parse::DirectiveKind::Run | jai_parse::DirectiveKind::RunAndInsert)
            ),
            DirectiveBlock => matches!(
                kind,
                Directive(
                    jai_parse::DirectiveKind::Modify
                        | jai_parse::DirectiveKind::Assert
                        | jai_parse::DirectiveKind::Expand
                )
            ),
            DirectivePathExpression(_) => matches!(
                kind,
                Directive(
                    jai_parse::DirectiveKind::Import
                        | jai_parse::DirectiveKind::Load
                        | jai_parse::DirectiveKind::ForeignLibrary
                        | jai_parse::DirectiveKind::ForeignSystemLibrary
                        | jai_parse::DirectiveKind::Library
                )
            ),
            DirectiveInsertExpression(_)
            | DirectiveInsertExpansion
            | DirectiveInsertScopeRedirection
            | DirectiveInsertBreakReplacement
            | DirectiveInsertContinueReplacement
            | DirectiveInsertRemoveReplacement => {
                matches!(kind, Directive(jai_parse::DirectiveKind::Insert))
            },
            DirectiveExistsQueryExpression | DirectiveExistsSyncExpression => {
                matches!(kind, Directive(jai_parse::DirectiveKind::Exists))
            },
            DirectiveModuleParameters => {
                matches!(
                    kind,
                    Directive(
                        jai_parse::DirectiveKind::ModuleParameters
                            | jai_parse::DirectiveKind::Import
                            | jai_parse::DirectiveKind::Load
                    )
                )
            },
            DirectiveProgramParameters | DirectiveCommonCode => matches!(
                kind,
                Directive(
                    jai_parse::DirectiveKind::Import
                        | jai_parse::DirectiveKind::Load
                        | jai_parse::DirectiveKind::ModuleParameters
                )
            ),
            DirectivePokeModule | DirectivePokeValue => {
                matches!(kind, Directive(jai_parse::DirectiveKind::PokeName))
            },
            DirectiveAddContextExpression => {
                matches!(kind, Directive(jai_parse::DirectiveKind::AddContext))
            },
            DirectiveOverlayTarget | DirectiveOverlayDeclarationOrUsing => {
                matches!(kind, Directive(jai_parse::DirectiveKind::Overlay))
            },
            DirectiveProcedureNameArgument => {
                matches!(kind, Directive(jai_parse::DirectiveKind::ProcedureName))
            },
            DirectiveAssembly => matches!(kind, Directive(jai_parse::DirectiveKind::Asm)),
            DirectiveAssertArgument(_) => {
                matches!(kind, Directive(jai_parse::DirectiveKind::Assert))
            },
            PushContextValue | PushContextBlock => matches!(kind, PushContext),
            TypeQueryOperand => matches!(kind, TypeQuery),
            ExpressionQueryOperand => matches!(kind, ExpressionQuery),
            ExtensionOperand(_) => matches!(kind, Extension { .. }),
        }
    }

    /// One variant names one field or list. Replacing a whole list must
    /// retire all its previous edges without changing individual slot IDs.
    pub fn same_family(self, other: Self) -> bool {
        std::mem::discriminant(&self) == std::mem::discriminant(&other)
    }
}

/// A comma-list occurrence's explicit declaration/assignment marker.
/// The modifier belongs to the occurrence, not the possibly shared child.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[repr(u8)]
pub enum CodeArgumentModifier {
    #[default]
    None = 0,
    Declare = 1,
    Assign = 2,
}

impl TryFrom<u64> for CodeArgumentModifier {
    type Error = ();

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        match value {
            value if value == Self::None as u64 => Ok(Self::None),
            value if value == Self::Declare as u64 => Ok(Self::Declare),
            value if value == Self::Assign as u64 => Ok(Self::Assign),
            _ => Err(()),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodeNodeChild {
    pub role: CodeChildRole,
    pub node: CodeNodeId,
    pub modifier: CodeArgumentModifier,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodeNode {
    pub id: CodeNodeId,
    pub kind: CodeNodeKind,
    pub flags: CodeNodeFlags,
    pub source: crate::CodeSyntaxSource,
    /// A scope explicitly supplied at recapture. Unlike source custody this
    /// can apply even to a fresh node. It never grants authority on the wire.
    #[serde(skip)]
    pub lookup_scope: Option<std::sync::Arc<crate::CodeNodeSource>>,
    /// Parent-owned source slots, or generated syntax without parsed slots.
    pub presentation: crate::CodePresentation,
    /// For declarations and procedure headers this is only the binding name
    /// or its replacement. The rest of the syntax belongs to source and edges.
    pub text: Option<String>,
    pub literal: Option<CodeLiteralValue>,
    /// Owned syntax edges in source/role order; pointer-like references are not
    /// children and live in their dedicated fields.
    pub child_edges: Vec<CodeNodeChild>,
    /// The load directive that owns this source node, in the loaded file's
    /// parent source tree.
    pub enclosing_load: Option<CodeNodeReference>,
    /// ASCII or named `Compiler.Operator_Type` discriminant for operator nodes.
    pub operator_type: Option<u32>,
    /// Published `Type_Info` image id for this node's expression type, when a
    /// real type has been stamped by sema. `None` means the type is not known
    /// yet (pre-typecheck, `#insert` synthesis, unresolved ident) — never
    /// invent from a name. Schema surface is `Code_Node.type: *Type_Info`.
    /// Image ids are local to one compiler process, so they do not cross the
    /// worker boundary.
    #[serde(skip)]
    pub type_info_id: Option<TypeInfoId>,
    /// HIR declaration identity in this CodeTree owner's arena.
    #[serde(skip)]
    pub semantic_declaration_id: Option<u32>,
    /// Exact source type-syntax range. The schema range may cover a surrounding
    /// literal rather than the type occurrence.
    #[serde(skip)]
    pub semantic_type_syntax_range: Option<TextRange>,
    /// Canonical provider declaration for a captured identifier. Unlike
    /// `semantic_declaration_id`, this identity remains meaningful when the
    /// Code tree is inserted into another HIR owner or worker.
    pub semantic_provider_declaration: Option<CodeProviderDeclaration>,
    /// Exact provider declarations nested within a type spelling, such as the
    /// base name in `Container.Callback`.
    pub semantic_type_provider_anchors: Vec<CodeProviderTypeAnchor>,
    /// Schema-defined fields that are not owned child edges or existing
    /// semantic sidecars.
    pub metadata: CodeNodeData,
    /// Selected call facts are attached to this exact CodeTree revision.
    /// Generic CodeTree serialization drops these process-local references.
    #[serde(skip)]
    pub procedure_call: Option<CodeProcedureCallMetadata>,
    /// Header-only semantic flags carried by TYPECHECKED procedure graphs.
    /// Ordinary nodes keep the zero value.
    pub procedure_flags: CodeProcedureFlags,
    pub procedure_argument_count: u32,
}

impl CodeNode {
    /// Distinguish an authored path-less module statement from a written
    /// empty string, which has its own literal occurrence.
    pub fn has_omitted_module_path(&self) -> bool {
        matches!(
            self.metadata,
            CodeNodeData::DirectiveImport { .. } | CodeNodeData::DirectiveLoad { .. }
        ) && self.source.location().is_some()
            && self
                .child(CodeChildRole::DirectivePathExpression(0))
                .is_none()
            && self.metadata.directive_path_name() == Some(&[])
    }

    /// Discard descriptions derived from a checked use after its syntax changes.
    /// Source custody and grammar back-links remain available for rechecking.
    pub fn invalidate_checked_descriptions(&mut self) {
        self.type_info_id = None;
        self.procedure_call = None;
        match &mut self.metadata {
            CodeNodeData::If { static_flags, .. } => *static_flags = CodeStaticIfFlags::empty(),
            CodeNodeData::For {
                macro_expansion_procedure_call,
                ..
            } => *macro_expansion_procedure_call = None,
            CodeNodeData::MakeVarargs {
                element_type,
                is_for_non_native_calling_convention,
            } => {
                *element_type = None;
                *is_for_non_native_calling_convention = None;
            },
            CodeNodeData::DirectiveLoad {
                fully_pathed_filename,
                loaded_string,
                ..
            } => {
                fully_pathed_filename.clear();
                loaded_string.clear();
            },
            _ => {},
        }
    }

    /// Construct fresh syntax without a captured source, lookup context or
    /// checked metadata. Admission supplies new lexical identities at insertion.
    pub fn unbound(id: CodeNodeId, kind: CodeNodeKind) -> Self {
        let metadata = CodeNodeData::for_kind(&kind);
        Self {
            id,
            kind,
            flags: CodeNodeFlags::default(),
            source: crate::CodeSyntaxSource::Unbound,
            lookup_scope: None,
            presentation: crate::CodePresentation::Synthesized,
            text: None,
            literal: None,
            child_edges: Vec::new(),
            enclosing_load: None,
            operator_type: None,
            type_info_id: None,
            semantic_declaration_id: None,
            semantic_type_syntax_range: None,
            semantic_provider_declaration: None,
            semantic_type_provider_anchors: Vec::new(),
            metadata,
            procedure_call: None,
            procedure_flags: CodeProcedureFlags::default(),
            procedure_argument_count: 0,
        }
    }

    /// Non-owning graph links. These participate in closure retention, never
    /// in syntax-child cycle detection.
    pub fn references(&self) -> impl Iterator<Item = CodeNodeReference> + '_ {
        self.enclosing_load
            .into_iter()
            .chain(self.metadata.graph_reference())
            .chain(self.procedure_call.iter().flat_map(|call| {
                call.resolved_procedure_expression
                    .into_iter()
                    .chain(call.arguments_sorted.iter().flatten().copied())
                    .chain(call.macro_expansion_block)
            }))
    }

    pub fn try_for_each_reference<E>(
        &self,
        visit: impl FnMut(CodeNodeReference) -> Result<(), E>,
    ) -> Result<(), E> {
        self.references().try_for_each(visit)
    }

    pub fn child(&self, role: CodeChildRole) -> Option<CodeNodeId> {
        self.child_edges
            .iter()
            .find(|edge| edge.role == role)
            .map(|edge| edge.node)
    }

    pub fn children(&self) -> impl Iterator<Item = CodeNodeId> + '_ {
        self.child_edges.iter().map(|edge| edge.node)
    }

    pub fn children_with<'a>(
        &'a self,
        mut accepts: impl FnMut(CodeChildRole) -> bool + 'a,
    ) -> impl Iterator<Item = CodeNodeId> + 'a {
        self.child_edges
            .iter()
            .filter(move |edge| accepts(edge.role))
            .map(|edge| edge.node)
    }

    /// Lossless note spelling, including `@`, quotes, and any payload.
    pub fn note_source_spelling(&self) -> Option<&str> {
        (self.kind == CodeNodeKind::Note)
            .then_some(self.text.as_deref())
            .flatten()
    }

    /// Decoded Compiler API text; source rendering uses `note_source_spelling`.
    ///
    /// Returns `None` for a node without a note spelling and retains a
    /// decoding error for a malformed spelling.
    pub fn note_text(&self) -> Result<Option<Vec<u8>>, jai_parse::StringLiteralError> {
        self.note_source_spelling()
            .map(|spelling| jai_parse::decode_note_text(spelling.as_bytes()))
            .transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn syntax_flag_edits_preserve_high_bits_and_reject_overflow() {
        use CodeNodeDataValue::Integer;

        for (kind, field, bits, overflow) in [
            (
                CodeNodeKind::Declaration,
                CodeNodeField::DeclarationFlags,
                0x8000_0000,
                1 << 32,
            ),
            (CodeNodeKind::For, CodeNodeField::ForFlags, 0x80, 1 << 8),
            (
                CodeNodeKind::If,
                CodeNodeField::IfFlags,
                0x8000_0000,
                1 << 32,
            ),
            (
                CodeNodeKind::TypeInstantiation,
                CodeNodeField::TypeInstantiationFlags,
                0x8000_0000,
                1 << 32,
            ),
        ] {
            let mut data = CodeNodeData::for_kind(&kind);
            assert_eq!(data.set_syntax_field(field, Integer(bits)), Some(()));
            assert_eq!(data.field(field), Some(Integer(bits)));
            let before = data.clone();
            assert_eq!(data.set_syntax_field(field, Integer(bits | overflow)), None);
            assert_eq!(data, before);
        }
    }

    #[test]
    fn library_flag_edits_preserve_known_and_unknown_bits() {
        use CodeNodeDataValue::Integer;

        let kind = CodeNodeKind::Directive(DirectiveKind::ForeignLibrary);
        let mut data = CodeNodeData::for_kind(&kind);
        let field = CodeNodeField::DirectiveLibraryFlags;
        let known =
            CodeDirectiveLibraryFlags::IS_SYSTEM_LIBRARY | CodeDirectiveLibraryFlags::LINK_ALWAYS;
        let bits = u64::from(known.bits()) | 0x8000_0000;
        assert_eq!(data.set_syntax_field(field, Integer(bits)), Some(()));
        assert!(matches!(
            &data,
            CodeNodeData::DirectiveLibrary { flags, .. } if flags.contains(known)
        ));
        assert_eq!(data.field(field), Some(Integer(bits)));
        assert_eq!(
            data.syntax_kind(&kind),
            Some(CodeNodeKind::Directive(DirectiveKind::ForeignSystemLibrary))
        );
        assert_eq!(
            data.set_syntax_field(field, Integer(bits | (1 << 32))),
            None
        );
        assert_eq!(data.field(field), Some(Integer(bits)));
    }

    #[test]
    fn type_directive_modifier_bits_are_owned_by_spelling() {
        use CodeNodeDataValue::Integer;

        let mut data = CodeNodeData::for_kind(&CodeNodeKind::TypeInstantiation);
        let field = CodeNodeField::TypeInstantiationFlags;
        let retained = CodeTypeInstantiationFlags::from_bits_retain(0x8000_0000)
            | CodeTypeInstantiationFlags::TYPE_DIRECTIVE;
        let with_distinct = retained | CodeTypeInstantiationFlags::TYPE_DIRECTIVE_DISTINCT;
        assert_eq!(
            data.set_syntax_field(field, Integer(u64::from(with_distinct.bits()))),
            Some(())
        );
        assert!(matches!(
            &data,
            CodeNodeData::TypeInstantiation { flags, modifiers, .. }
                if *flags == retained && modifiers.as_slice() == ["distinct"]
        ));
        assert_eq!(
            data.field(field),
            Some(Integer(u64::from(with_distinct.bits())))
        );
        let without_directive = CodeTypeInstantiationFlags::TYPE_DIRECTIVE_DISTINCT.bits();
        assert_eq!(
            data.set_syntax_field(field, Integer(u64::from(without_directive))),
            None
        );
        assert_eq!(
            data.field(field),
            Some(Integer(u64::from(with_distinct.bits())))
        );
    }

    #[test]
    fn run_flags_preserve_the_independent_host_modifier() {
        let mut data = CodeNodeData::DirectiveRun(CodeRunSyntax::new(
            CodeRunMode::Host,
            CodeDirectiveRunFlags::empty(),
            Vec::new(),
        ));
        data.set_syntax_field(
            CodeNodeField::DirectiveRunFlags,
            CodeNodeDataValue::Integer(u64::from(CodeDirectiveRunFlags::STALLABLE.bits())),
        )
        .unwrap();
        assert!(matches!(
            &data,
            CodeNodeData::DirectiveRun(syntax) if syntax.mode() == CodeRunMode::HostStallable
        ));
        data.set_syntax_field(
            CodeNodeField::DirectiveRunFlags,
            CodeNodeDataValue::Integer(0),
        )
        .unwrap();
        assert!(matches!(
            &data,
            CodeNodeData::DirectiveRun(syntax) if syntax.mode() == CodeRunMode::Host
        ));
        let mut combined = CodeNodeData::DirectiveRun(CodeRunSyntax::new(
            CodeRunMode::HostStallable,
            CodeDirectiveRunFlags::empty(),
            Vec::new(),
        ));
        combined
            .set_syntax_field(
                CodeNodeField::DirectiveRunFlags,
                CodeNodeDataValue::Integer(u64::from(CodeDirectiveRunFlags::STALLABLE.bits())),
            )
            .unwrap();
        assert!(matches!(
            &combined,
            CodeNodeData::DirectiveRun(syntax) if syntax.mode() == CodeRunMode::HostStallable
        ));
        combined
            .set_syntax_field(
                CodeNodeField::DirectiveRunFlags,
                CodeNodeDataValue::Integer(0),
            )
            .unwrap();
        assert!(matches!(
            &combined,
            CodeNodeData::DirectiveRun(syntax) if syntax.mode() == CodeRunMode::Host
        ));
        let mut ordinary = CodeNodeData::DirectiveRun(CodeRunSyntax::default());
        ordinary
            .set_syntax_field(
                CodeNodeField::DirectiveRunFlags,
                CodeNodeDataValue::Integer(u64::from(CodeDirectiveRunFlags::STALLABLE.bits())),
            )
            .unwrap();
        assert!(matches!(
            &ordinary,
            CodeNodeData::DirectiveRun(syntax) if syntax.mode() == CodeRunMode::Stallable
        ));
        ordinary
            .set_syntax_field(
                CodeNodeField::DirectiveRunFlags,
                CodeNodeDataValue::Integer(0),
            )
            .unwrap();
        assert!(matches!(
            &ordinary,
            CodeNodeData::DirectiveRun(syntax) if syntax.mode() == CodeRunMode::Ordinary
        ));
    }

    #[test]
    fn extract_index_is_explicit_signed_data() {
        let index = i64::MIN;
        assert_eq!(CodeNodeKind::Extract.jai_code_node_kind_value(), 22);
        assert_eq!(
            JaiCodeNodeKindTag::from_value(22)
                .unwrap()
                .into_code_node_kind(),
            Some(CodeNodeKind::Extract)
        );
        assert_eq!(
            CodeNodeData::Extract { index: Some(index) }.field(CodeNodeField::ExtractIndex),
            Some(CodeNodeDataValue::Signed(index))
        );
        assert_eq!(
            CodeNodeData::Extract { index: None }.field(CodeNodeField::ExtractIndex),
            None,
            "an unselected Extract must not acquire a default index"
        );
    }
}
