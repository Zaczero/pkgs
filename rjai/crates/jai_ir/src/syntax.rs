//! Closed source-language roles and stable, file-local syntax continuations.

use std::sync::Arc;

use jai_base::TextRange;
use jai_core::SymId;
pub use jai_parse::DirectiveKind;
use jai_parse::NodeId;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeclarationKind {
    Constant,
    Inferred,
    TypedInitialized,
    Typed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UsingForm {
    Statement,
    Field,
    EnumBody,
    InlineImport,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UsingModifierKind {
    Except,
    Only,
    Map,
    Invalid,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DirectiveInsertOptionKind {
    BreakReplacement,
    ContinueReplacement,
    RemoveReplacement,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConditionalBranch {
    Then,
    Else,
    /// Zero-based `case` ordinal, including defaults and empty arms.
    Case(u32),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TypeSyntaxAggregateKind {
    Struct,
    Union,
    Enum,
    EnumFlags,
    Interface,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PolyRestrictionKind {
    Subtype,
    Interface,
    /// Anonymous struct restrictions match required members
    /// structurally, allow extras, and accept any struct for an empty shape.
    AnonymousStruct,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TypeProcedureBinder {
    Polymorphic,
    CompileTime,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TypeProcedureSpread {
    Leading,
    BeforeType,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum UnsupportedTypeSyntax {
    Empty,
    NoTokens,
    TrailingTokens,
    NestingLimit,
    PolyMarkerWithoutName,
    PolyMarkerNameNotIdentifier,
    CallingDirectiveWithoutProcedure,
    ExpectedTypeName,
    UnexpectedToken,
    UnclosedApplication,
    MalformedAggregateArgument,
    UnclosedTypeOf,
    UnclosedProcedureParameters,
    UnclosedReturnGroup,
    UnclosedResizableArray,
    UnclosedFixedArray,
    /// A return slot spelled `:= default`, whose type the default supplies.
    InferredReturnType,
    /// A parameter spelled `name := default`, whose type the default supplies.
    InferredParameterType,
    MalformedUsingOnly,
    DuplicateSpread,
    ParameterWithoutType,
    MalformedConstraint,
    ConstraintWithoutPoly,
    AmbiguousGroupedModifiers,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CastMode {
    Checked,
    Unchecked,
    Truncate,
    Force,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModuleDirectiveKind {
    Import,
    Load,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModuleParameterGroup {
    Instance,
    Program,
}

/// An anchor issued by the owning file. Outline rows stay live; replay nodes do not.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SyntaxAnchor(pub(crate) Anchor);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Anchor {
    Outline(NodeId),
    Replay(TextRange),
}

/// The exact source span of a replayable expression in its owning file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SyntaxExpressionRef(pub(crate) TextRange);

/// The exact payload of a `#code` in the owning fragment. Its parser
/// role is retained so replay does not have to guess from the bytes or the
/// eventual insertion site.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum QuoteSyntax {
    /// `#code,null` is a Code value without a syntax object or capture site.
    Null,
    Statement(SyntaxAnchor),
    Expression(SyntaxAnchor),
}

/// Stable source-only projection of a module import or load.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModuleDirectiveSite {
    pub owner: SyntaxAnchor,
    pub directive_token: usize,
    pub kind: ModuleDirectiveKind,
    pub range: TextRange,
    /// An absent usable operand retains the deferred request diagnostic.
    /// A rejected operand already carries its more specific diagnostic.
    pub operand: Result<Option<ModuleDirectiveOperand>, Box<jai_core::Diag>>,
    pub modifiers: Vec<crate::DirectiveModifier>,
    pub argument_groups: Vec<ModuleArgumentGroup>,
    pub conditional_branches: Vec<ConditionalBranchRef>,
}

impl ModuleDirectiveSite {
    /// A named module or explicit path, never inline Jai text or a rejected operand.
    pub fn path(&self) -> Option<&ModuleDirectivePath> {
        match self.operand.as_ref().ok()?.as_ref()? {
            ModuleDirectiveOperand::Path(path) => Some(path),
            ModuleDirectiveOperand::Inline { .. } => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModulePathKind {
    Named,
    File,
    Directory,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ModuleDirectiveOperand {
    Path(ModuleDirectivePath),
    /// Literal source bytes and their generating operand in the owning file.
    Inline {
        bytes: Arc<[u8]>,
        range: TextRange,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModuleDirectivePath {
    pub kind: ModulePathKind,
    pub token: usize,
    pub value: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConditionalBranchRef {
    pub owner: SyntaxAnchor,
    pub branch: ConditionalBranch,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModuleArgumentGroup {
    pub kind: ModuleParameterGroup,
    pub range: TextRange,
    pub arguments: Vec<ModuleArgument>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ModuleArgument {
    pub name: Option<SymId>,
    pub value: SyntaxExpressionRef,
    pub range: TextRange,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModuleParametersSite {
    pub owner: SyntaxAnchor,
    pub directive_token: usize,
    pub range: TextRange,
    /// Innermost arm that must be selected for these formals to exist.
    pub branch: Option<crate::BranchId>,
    /// Unguarded common code is independent of the selected instance.
    pub common: bool,
    pub groups: Vec<ModuleParameterGroupSite>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModuleParameterGroupSite {
    pub kind: ModuleParameterGroup,
    pub parameters: Vec<ModuleParameter>,
}

/// The same formal syntax may need different earlier bindings at each import.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModuleParameterHeader {
    Shared(SyntaxAnchor),
    Dependent(SyntaxAnchor),
    /// A $T/interface restriction takes a type, not a value of type $T.
    Interface,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ModuleParameter {
    pub name: SymId,
    /// Grouped formals share a single authored header.
    pub header: Option<ModuleParameterHeader>,
    pub default: Option<SyntaxExpressionRef>,
    pub range: TextRange,
}

pub use jai_parse::{
    IntegerLiteralError, NumberKind, decode_integer_literal, decode_wide_integer_literal,
    is_plain_identifier, normalize_number_literal,
};
