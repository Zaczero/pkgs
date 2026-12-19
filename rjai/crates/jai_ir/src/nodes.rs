//! Compact node rows and their typed read views. IDs and lists are local to the
//! fragment that issued them. Literal bytes still belong to that fragment's source.

use std::fmt;
use std::num::NonZeroUsize;

use jai_base::{Inlining, TextRange};
use jai_core::index::optional;
use jai_core::{ExtraList, ExtraRecord, ExtraRef, PodU32, SymId, define_index};

use crate::{
    CastMode, DeclKind, DeclarationKind, DirectiveInsertOptionKind, DirectiveKind, NumberKind,
    PolyRestrictionKind, SyntaxAnchor, SyntaxExpressionRef, TypeProcedureBinder,
    TypeProcedureSpread, TypeSyntaxAggregateKind, UnsupportedTypeSyntax, UsingForm,
    UsingModifierKind,
};

// Parser node identities (SyntaxAnchor) are distinct from all lowered node IDs.
define_index!(pub struct FileAstId, unordered);
define_index!(pub struct FragmentId, unordered);
define_index!(pub struct LocalDeclId, ordered);
define_index!(pub struct LocalExprId, unordered);
define_index!(pub struct LocalStmtId, unordered);
define_index!(pub struct LocalTypeId, unordered);
define_index!(pub struct LocalProcId, unordered);
define_index!(pub struct LocalAggregateId, unordered);
define_index!(pub struct LocalDirectiveId, unordered);
define_index!(pub struct LocalUsingId, unordered);
define_index!(pub struct LocalTokenId, unordered);
define_index!(pub struct LocalLengthId, unordered);
define_index!(pub struct LocalQuoteId, unordered);

impl FragmentId {
    pub const ROOT: Self = Self::from_u32(0);
}

/// A fragment-qualified node reference. `index` is the zero-based local ID;
/// the operation using a `NodeRef` supplies its domain (statement, expression, etc.).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct NodeRef {
    pub fragment: FragmentId,
    pub index: u32,
}

/// A qualified node with a statically enforced local index domain.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TypedNodeRef<I> {
    pub fragment: FragmentId,
    pub id: I,
}

pub type ExprRef = TypedNodeRef<LocalExprId>;
pub type DirectiveRef = TypedNodeRef<LocalDirectiveId>;

/// A homogeneous list in the fragment's shared side buffer. Empty lists occupy
/// no space. Read with `Fragment::list`; raw buffer offsets are private.
pub struct List<T>(pub(super) Option<ExtraList<T>>);

impl<T> Copy for List<T> {}
impl<T> Clone for List<T> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<T> List<T> {
    pub const EMPTY: Self = Self(None);

    pub const fn is_empty(self) -> bool {
        self.0.is_none()
    }
}
impl<T> fmt::Debug for List<T> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_empty() {
            out.write_str("[]")
        } else {
            write!(out, "list@{}", ExtraList::to_packed(self.0))
        }
    }
}

/// One word of a fixed side record. Node rows instead use ordinary typed Rust
/// fields; no tag casts, manual field offsets or unsafe code are needed.
trait Word: Sized {
    fn pack(self) -> u32;
    fn unpack(word: u32) -> Self;
}
impl<I: PodU32> Word for I {
    fn pack(self) -> u32 {
        self.to_u32()
    }
    fn unpack(word: u32) -> Self {
        I::from_u32(word)
    }
}
impl<T> Word for List<T> {
    fn pack(self) -> u32 {
        ExtraList::to_packed(self.0)
    }
    fn unpack(word: u32) -> Self {
        Self(ExtraList::from_packed(word))
    }
}

const fn bit(flag: bool) -> u32 {
    flag as u32
}

/// An authored identifier and the number of enclosing expansions it escapes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Name {
    pub symbol: SymId,
    pub backticks: u8,
}

impl Name {
    pub fn is_discard(self) -> bool {
        self.symbol == SymId::UNDERSCORE && self.backticks == 0
    }
}

#[derive(Clone, Copy, Debug)]
pub enum LiteralKind {
    Number(NumberKind),
    String,
    HereString,
    Character,
    Bool(bool),
    Null,
}

impl LiteralKind {
    pub fn hint(self) -> jai_core::diag::ValueHint {
        use jai_core::diag::ValueHint;
        match self {
            Self::Number(_) | Self::Character => ValueHint::Number,
            Self::String | Self::HereString => ValueHint::String,
            Self::Bool(_) => ValueHint::Bool,
            Self::Null => ValueHint::Unknown,
        }
    }
}

// A closed compact form with ordinary match arms, rather than a string or a
// second lookup in the lexer for each visited operation.
macro_rules! operators {
    ($($name:ident = $text:literal),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        #[repr(u8)]
        pub enum Operator { $($name),+ }

        impl Operator {
            pub fn from_spelling(spelling: &str) -> Option<Self> {
                Some(match spelling { $($text => Self::$name,)+ _ => return None })
            }
            pub const fn spelling(self) -> &'static str {
                match self { $(Self::$name => $text,)+ }
            }
        }
    };
}
operators! {
    Plus = "+", Minus = "-", Star = "*", Slash = "/", Modulo = "%", Bang = "!", Tilde = "~",
    Ampersand = "&", Pipe = "|", Caret = "^", ShiftLeft = "<<", ShiftRight = ">>",
    RotateLeft = "<<<", RotateRight = ">>>",
    Equal = "==", NotEqual = "!=", Less = "<", Greater = ">", LessEqual = "<=", GreaterEqual = ">=",
    LogicalAnd = "&&", LogicalOr = "||", Range = "..", Dereference = ".*", Assign = "=",
    AddAssign = "+=", SubAssign = "-=", MulAssign = "*=", DivAssign = "/=", ModAssign = "%=",
    AndAssign = "&=", OrAssign = "|=", XorAssign = "^=", LeftAssign = "<<=", RightAssign = ">>=",
    RotateLeftAssign = "<<<=", RotateRightAssign = ">>>=",
    LogicalAndAssign = "&&=", LogicalOrAssign = "||=", ContextOverride = ",,", Poly = "$", AutoBake = "$$", ColonAssign = ":=",
    PostfixIncrement = "++", PostfixDecrement = "--",
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Builtin {
    IsConstant,
    SizeOf,
    AlignOf,
    TypeOf,
    CodeOf,
    TypeInfo,
    InitializerOf,
}

impl Builtin {
    pub fn queries_operand(self) -> bool {
        matches!(
            self,
            Self::TypeOf | Self::CodeOf | Self::SizeOf | Self::AlignOf | Self::IsConstant
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EvalPhase {
    Runtime,
    CompileTime,
}

#[derive(Clone, Copy, Debug)]
pub struct CallArg {
    pub name: Option<SymId>,
    /// `..` belongs to the argument, not the value expression.
    pub spread: bool,
    pub after_context_separator: bool,
    pub value: LocalExprId,
}
impl ExtraRecord for CallArg {
    const WORDS: NonZeroUsize = NonZeroUsize::new(3).unwrap();
    fn encode(&self, out: &mut [u32]) {
        let Self {
            name,
            spread,
            after_context_separator,
            value,
        } = *self;
        out.copy_from_slice(&[
            optional::pack(name),
            bit(spread) | bit(after_context_separator) << 1,
            value.pack(),
        ]);
    }
    fn decode(words: &[u32]) -> Self {
        let &[name, spread, value] = words else {
            unreachable!("call argument width")
        };
        Self {
            name: optional::unpack(name),
            spread: spread & 1 != 0,
            after_context_separator: spread & 2 != 0,
            value: Word::unpack(value),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct IfExpr {
    pub phase: EvalPhase,
    pub condition: LocalExprId,
    pub yes: Option<LocalExprId>,
    pub no: Option<LocalExprId>,
}
impl ExtraRecord for IfExpr {
    const WORDS: NonZeroUsize = NonZeroUsize::new(4).unwrap();
    fn encode(&self, out: &mut [u32]) {
        let Self {
            phase,
            condition,
            yes,
            no,
        } = *self;
        out.copy_from_slice(&[
            bit(phase == EvalPhase::CompileTime),
            condition.pack(),
            optional::pack(yes),
            optional::pack(no),
        ]);
    }
    fn decode(words: &[u32]) -> Self {
        let &[compile, condition, yes, no] = words else {
            unreachable!("conditional expression width")
        };
        Self {
            phase: phase(compile),
            condition: Word::unpack(condition),
            yes: optional::unpack(yes),
            no: optional::unpack(no),
        }
    }
}

fn phase(word: u32) -> EvalPhase {
    if word == 0 {
        EvalPhase::Runtime
    } else {
        EvalPhase::CompileTime
    }
}

#[derive(Clone, Copy, Debug)]
pub struct AsmStmt {
    pub body: TextRange,
    pub features: List<SymId>,
}
impl ExtraRecord for AsmStmt {
    const WORDS: NonZeroUsize = NonZeroUsize::new(3).unwrap();
    fn encode(&self, out: &mut [u32]) {
        out.copy_from_slice(&[self.body.start, self.body.end, self.features.pack()]);
    }
    fn decode(words: &[u32]) -> Self {
        Self {
            body: TextRange {
                start: words[0],
                end: words[1],
            },
            features: Word::unpack(words[2]),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct IfStmt {
    pub phase: EvalPhase,
    pub is_switch: bool,
    pub exhaustive: bool,
    pub condition: Option<LocalExprId>,
    pub yes: Option<LocalStmtId>,
    pub no: Option<LocalStmtId>,
}
impl ExtraRecord for IfStmt {
    const WORDS: NonZeroUsize = NonZeroUsize::new(4).unwrap();
    fn encode(&self, out: &mut [u32]) {
        let Self {
            phase,
            is_switch,
            exhaustive,
            condition,
            yes,
            no,
        } = *self;
        out.copy_from_slice(&[
            bit(phase == EvalPhase::CompileTime) | bit(is_switch) << 1 | bit(exhaustive) << 2,
            optional::pack(condition),
            optional::pack(yes),
            optional::pack(no),
        ]);
    }
    fn decode(words: &[u32]) -> Self {
        let &[compile, condition, yes, no] = words else {
            unreachable!("conditional statement width")
        };
        Self {
            phase: phase(compile & 1),
            is_switch: compile & 2 != 0,
            exhaustive: compile & 4 != 0,
            condition: optional::unpack(condition),
            yes: optional::unpack(yes),
            no: optional::unpack(no),
        }
    }
}

bitflags::bitflags! {
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct ForFlags: u8 {
        const POINTER = 1 << 0;
        const REVERSE = 1 << 1;
        const V2 = 1 << 2;
        const RECOVERED = 1 << 3;
    }
}

#[derive(Clone, Copy, Debug)]
pub struct ForLoop {
    pub flags: ForFlags,
    pub selector: Option<Name>,
    pub value: Option<Name>,
    pub index: Option<Name>,
    pub pointer_condition: Option<LocalExprId>,
    pub reverse_condition: Option<LocalExprId>,
    pub iteration: Option<LocalExprId>,
    pub body: Option<LocalStmtId>,
}
impl ExtraRecord for ForLoop {
    const WORDS: NonZeroUsize = NonZeroUsize::new(8).unwrap();
    fn encode(&self, out: &mut [u32]) {
        let Self {
            flags,
            selector,
            value,
            index,
            pointer_condition,
            reverse_condition,
            iteration,
            body,
        } = *self;
        let name = |n: Option<Name>| optional::pack(n.map(|n| n.symbol));
        let ticks = |n: Option<Name>| n.map_or(0, |n| u32::from(n.backticks));
        let modes = u32::from(flags.bits())
            | ticks(selector) << 8
            | ticks(value) << 16
            | ticks(index) << 24;
        out.copy_from_slice(&[
            modes,
            name(selector),
            name(value),
            name(index),
            optional::pack(pointer_condition),
            optional::pack(reverse_condition),
            optional::pack(iteration),
            optional::pack(body),
        ]);
    }
    fn decode(words: &[u32]) -> Self {
        let &[
            modes,
            selector,
            value,
            index,
            pointer,
            reverse,
            iteration,
            body,
        ] = words
        else {
            unreachable!("for loop width")
        };
        let name =
            |symbol, backticks| optional::unpack(symbol).map(|symbol| Name { symbol, backticks });
        let [flags, selector_ticks, value_ticks, index_ticks] = modes.to_le_bytes();
        Self {
            flags: ForFlags::from_bits_retain(flags),
            selector: name(selector, selector_ticks),
            value: name(value, value_ticks),
            index: name(index, index_ticks),
            pointer_condition: optional::unpack(pointer),
            reverse_condition: optional::unpack(reverse),
            iteration: optional::unpack(iteration),
            body: optional::unpack(body),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum InvalidLength {
    NotInteger,
    Invalid,
    OutOfRange,
}

#[derive(Clone, Copy, Debug)]
pub enum Length {
    Literal(u64),
    Invalid(InvalidLength),
    Symbolic {
        name: SymId,
        expression: LocalExprId,
    },
    Expression(LocalExprId),
}

#[derive(Clone, Copy, Debug)]
pub enum TypeArg {
    Type {
        name: Option<SymId>,
        ty: LocalTypeId,
    },
    Value {
        name: Option<SymId>,
        value: LocalExprId,
    },
}
impl ExtraRecord for TypeArg {
    const WORDS: NonZeroUsize = NonZeroUsize::new(3).unwrap();
    fn encode(&self, out: &mut [u32]) {
        let (tag, name, value) = match *self {
            Self::Type { name, ty } => (0, name, ty.pack()),
            Self::Value { name, value } => (1, name, value.pack()),
        };
        out.copy_from_slice(&[tag, optional::pack(name), value]);
    }
    fn decode(words: &[u32]) -> Self {
        let &[tag, name, value] = words else {
            unreachable!("type argument width")
        };
        let name = optional::unpack(name);
        match tag {
            0 => Self::Type {
                name,
                ty: Word::unpack(value),
            },
            1 => Self::Value {
                name,
                value: Word::unpack(value),
            },
            _ => unreachable!("type argument tag"),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct PolyType {
    pub name: SymId,
    pub compile_time: bool,
    pub restriction: Option<(PolyRestrictionKind, LocalTypeId)>,
}
impl ExtraRecord for PolyType {
    const WORDS: NonZeroUsize = NonZeroUsize::new(3).unwrap();
    fn encode(&self, out: &mut [u32]) {
        let Self {
            name,
            compile_time,
            restriction,
        } = *self;
        let (kind, ty) = match restriction {
            None => (0, 0),
            Some((kind, ty)) => (
                match kind {
                    PolyRestrictionKind::Subtype => 1,
                    PolyRestrictionKind::Interface => 2,
                    PolyRestrictionKind::AnonymousStruct => 3,
                },
                ty.pack(),
            ),
        };
        out.copy_from_slice(&[name.pack(), kind << 1 | bit(compile_time), ty]);
    }
    fn decode(words: &[u32]) -> Self {
        let &[name, flags, ty] = words else {
            unreachable!("polymorphic type width")
        };
        let kind = match flags >> 1 {
            0 => None,
            1 => Some(PolyRestrictionKind::Subtype),
            2 => Some(PolyRestrictionKind::Interface),
            3 => Some(PolyRestrictionKind::AnonymousStruct),
            _ => unreachable!("polymorphic restriction tag"),
        };
        Self {
            name: Word::unpack(name),
            compile_time: flags & 1 != 0,
            restriction: kind.map(|kind| (kind, Word::unpack(ty))),
        }
    }
}

/// Syntax whose type must come from its destination. A typed peer can
/// supply the destination of a bitwise mask or a runtime choice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContextualResult {
    Cast,
    EnumMember,
    Aggregate,
    EmptyArray,
    ArrayElement,
    Mixed,
}

impl ContextualResult {
    /// A mixed choice such as `ifx test then .A else xx n` needs a
    /// destination but isn't itself evidence of a leading-dot enum mask.
    pub(crate) fn with_peer(self, peer: Self) -> Self {
        if self == peer { self } else { Self::Mixed }
    }
}

/// Build a compact tagged row and its corresponding exhaustively matchable
/// view from one declaration. Rare wide cases name a typed fixed side record.
/// The primitive-repr inner tag shares the first aligned word with small fields.
/// A field after `;` is a derived fact on the stored row, not part of its syntax view.
macro_rules! nodes {
    ($row:ident, $storage:ident, $view:ident {
        $($case:ident $({ $($field:ident: $ty:ty),+ $(,)? $(; $flag:ident: $ft:ty)? })?),* $(,)?;
        $($wide:ident($record:ty $(; $wflag:ident: $wft:ty)?)),* $(,)?
    }) => {
        #[derive(Clone, Copy)]
        #[repr(C)]
        pub struct $row($storage);

        #[derive(Clone, Copy)]
        #[repr(u8)]
        enum $storage {
            $($case $({ $($flag: $ft,)? $($field: $ty),+ })?),*,
            $($wide { $($wflag: $wft,)? record: ExtraRef<$record> }),*
        }

        #[derive(Clone, Copy, Debug)]
        pub enum $view {
            $($case $({ $($field: $ty),+ })?),*,
            $($wide($record)),*
        }

        impl $row {
            pub(super) fn encode(view: $view, side: &mut jai_core::ExtraBuf) -> Self {
                Self(match view {
                    $($view::$case $({ $($field),+ })? => $storage::$case $({ $($flag: Default::default(),)? $($field),+ })?),*,
                    $($view::$wide(value) => $storage::$wide { $($wflag: Default::default(),)? record: side.push_record(&value) }),*
                })
            }
            pub(super) fn view(self, side: &jai_core::ExtraBuf) -> $view {
                match self.0 {
                    $($storage::$case $({ $($flag: _,)? $($field),+ })? => $view::$case $({ $($field),+ })?),*,
                    $($storage::$wide { $($wflag: _,)? record } => $view::$wide(side.record(record))),*
                }
            }
        }

        const _: () = assert!(size_of::<$row>() == 12);
    };
}

nodes! { ExprNode, ExprStorage, ExprView {
    Invalid, Skipped, Opaque, Uninitialized,
    Literal { kind: LiteralKind, token: LocalTokenId },
    Ident { symbol: SymId, backticks: u8 },
    Unary { op: Operator, value: LocalExprId; context: Option<ContextualResult> },
    Binary { op: Operator, lhs: LocalExprId, rhs: LocalExprId; context: Option<ContextualResult> },
    Tuple { values: List<LocalExprId> },
    Call { inlining: Inlining, callee: LocalExprId, args: List<CallArg> },
    Builtin { kind: Builtin, args: List<CallArg> },
    Member { base: Option<LocalExprId>, name: SymId },
    Index { base: LocalExprId, indices: List<LocalExprId> },
    Aggregate { is_array: bool, ty: Option<LocalTypeId>, fields: List<CallArg>; context: Option<ContextualResult> },
    BareBrace { literal: bool, body: LocalStmtId, fields: List<CallArg> },
    Cast { mode: CastMode, ty: Option<LocalTypeId>, value: LocalExprId },
    Procedure { header: LocalProcId },
    Lambda { header: Option<LocalProcId>, operands: List<LocalExprId> },
    Directive { directive: LocalDirectiveId },
    Block { body: LocalStmtId; context: Option<ContextualResult> },
    TypeValue { ty: LocalTypeId },
    Quoted { syntax: LocalQuoteId };
    If(IfExpr; context: Option<ContextualResult>)
} }

impl Operator {
    pub const fn is_mask(self) -> bool {
        matches!(self, Self::Ampersand | Self::Pipe | Self::Caret)
    }
}

impl ExprNode {
    /// Compute each compound result from already lowered children. Only
    /// a block's tail and an array's first element participate. A static
    /// branch supplies no evidence about which arm will be selected.
    pub(super) fn lower(
        view: ExprView,
        operands: &jai_core::IndexVec<LocalExprId, Self>,
        stmts: &jai_core::IndexVec<LocalStmtId, StmtNode>,
        side: &mut jai_core::ExtraBuf,
    ) -> Self {
        let mut row = Self::encode(view, side);
        let requirement = |id: LocalExprId| operands[id].contextual_result();
        let peers = |a, b| Some(requirement(a)?.with_peer(requirement(b)?));
        match &mut row.0 {
            ExprStorage::Unary {
                op: Operator::Tilde,
                value,
                context,
            } => {
                *context = requirement(*value);
            },
            ExprStorage::Binary {
                op,
                lhs,
                rhs,
                context,
            } if op.is_mask() => {
                *context = peers(*lhs, *rhs);
            },
            ExprStorage::If { context, .. } => {
                if let ExprView::If(IfExpr {
                    phase: EvalPhase::Runtime,
                    condition,
                    yes,
                    no,
                }) = view
                {
                    let yes = yes.unwrap_or(condition);
                    *context = match no {
                        Some(no) => peers(yes, no),
                        None => requirement(yes),
                    };
                }
            },
            ExprStorage::Block { body, context } => {
                if let StmtView::Block { statements } = stmts[*body].view(side)
                    && let Some(last) = side.list(statements.0).next_back()
                    && let StmtView::Expr { values } = stmts[last].view(side)
                {
                    let mut values = side.list(values.0);
                    if values.len() == 1 {
                        *context = values.next().and_then(requirement);
                    }
                }
            },
            ExprStorage::Aggregate {
                ty: None,
                fields,
                is_array,
                context,
            } => {
                *context = if !*is_array {
                    Some(ContextualResult::Aggregate)
                } else if let Some(first) = side.list(fields.0).next() {
                    requirement(first.value).map(|_| ContextualResult::ArrayElement)
                } else {
                    Some(ContextualResult::EmptyArray)
                };
            },
            _ => {},
        }
        row
    }

    pub(super) fn contextual_result(self) -> Option<ContextualResult> {
        match self.0 {
            ExprStorage::Member { base: None, .. } => Some(ContextualResult::EnumMember),
            ExprStorage::Cast { ty: None, .. } => Some(ContextualResult::Cast),
            ExprStorage::BareBrace { literal: true, .. } => Some(ContextualResult::Aggregate),
            ExprStorage::Unary { context, .. }
            | ExprStorage::Binary { context, .. }
            | ExprStorage::If { context, .. }
            | ExprStorage::Block { context, .. }
            | ExprStorage::Aggregate { context, .. } => context,
            _ => None,
        }
    }
}

/// A check that can be suppressed on a procedure or a lexical block.
#[derive(Clone, Copy, Debug)]
pub enum SuppressedCheck {
    ArrayBounds,
    ArithmeticOverflow,
}

impl SuppressedCheck {
    pub fn from_directive(kind: DirectiveKind) -> Option<Self> {
        match kind {
            DirectiveKind::NoArrayBoundsCheck => Some(Self::ArrayBounds),
            DirectiveKind::NoArithmeticOverflowCheck => Some(Self::ArithmeticOverflow),
            _ => None,
        }
    }
}

nodes! { StmtNode, StmtStorage, StmtView {
    Invalid, Empty,
    Block { statements: List<LocalStmtId> },
    Decl { decl: LocalDeclId },
    EmbeddedAggregate { aggregate: LocalAggregateId },
    Expr { values: List<LocalExprId> },
    While { condition: Option<LocalExprId>, body: Option<LocalStmtId> },
    Case { values: List<LocalExprId>, body: Option<LocalStmtId> },
    Return { values: List<LocalExprId>, backticks: u8 },
    Defer { body: Option<LocalStmtId>, backticks: u8 },
    SuppressCheck { check: SuppressedCheck, body: LocalStmtId },
    Break { label: Option<SymId>, backticks: u8 },
    Continue { label: Option<SymId>, backticks: u8 },
    Remove { value: Option<LocalExprId>, backticks: u8 },
    PushContext { defer_pop: bool, backticks: u8, value: Option<LocalExprId>, body: Option<LocalStmtId> },
    Directive { directive: LocalDirectiveId },
    Using { using: LocalUsingId };
    Assembly(AsmStmt), If(IfStmt), For(ForLoop)
} }

nodes! { TypeExprNode, TypeExprStorage, TypeExprView {
    Invalid { reason: UnsupportedTypeSyntax },
    Named { path: List<SymId> },
    Pointer { pointee: LocalTypeId },
    Reflected { operand: LocalExprId },
    Value { expression: LocalExprId },
    FixedArray { length: LocalLengthId, element: LocalTypeId },
    ResizableArray { element: LocalTypeId },
    ArrayView { element: LocalTypeId },
    Member { base: LocalTypeId, member: SymId },
    Procedure { header: LocalProcId },
    AnonymousAggregate { aggregate: LocalAggregateId },
    TypeDirective { modifiers: List<SymId>, inner: LocalTypeId },
    InlineTypeSet { typed: bool, name: SymId, types: List<LocalTypeId> };
    Poly(PolyType), Application(TypeApplication)
} }

#[derive(Clone, Copy, Debug)]
pub struct TypeApplication {
    pub base: LocalTypeId,
    pub args: List<TypeArg>,
    pub value_expression: Option<LocalExprId>,
    pub member_values: List<MemberValue>,
}
impl ExtraRecord for TypeApplication {
    const WORDS: NonZeroUsize = NonZeroUsize::new(4).unwrap();
    fn encode(&self, out: &mut [u32]) {
        let Self {
            base,
            args,
            value_expression,
            member_values,
        } = *self;
        out.copy_from_slice(&[
            base.pack(),
            args.pack(),
            optional::pack(value_expression),
            member_values.pack(),
        ]);
    }
    fn decode(words: &[u32]) -> Self {
        let &[base, args, value, member_values] = words else {
            unreachable!("type application width")
        };
        Self {
            base: Word::unpack(base),
            args: Word::unpack(args),
            value_expression: optional::unpack(value),
            member_values: Word::unpack(member_values),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct MemberValue {
    pub position: u32,
    pub expression: LocalExprId,
}
impl ExtraRecord for MemberValue {
    const WORDS: NonZeroUsize = NonZeroUsize::new(2).unwrap();
    fn encode(&self, out: &mut [u32]) {
        out.copy_from_slice(&[self.position, self.expression.pack()]);
    }
    fn decode(words: &[u32]) -> Self {
        let &[position, expression] = words else {
            unreachable!("member value width")
        };
        Self {
            position,
            expression: Word::unpack(expression),
        }
    }
}

/// One declaration group. All names share the original initializer list.
#[derive(Debug)]
pub struct Declaration {
    pub syntax: SyntaxAnchor,
    pub kind: DeclarationKind,
    pub targets: smallvec::SmallVec<[DeclTarget; 1]>,
    pub union_case: Option<LocalExprId>,
    pub initializer: Initializer,
    pub notes: Box<[TextRange]>,
    pub modifiers: List<LocalDirectiveId>,
}

#[derive(Clone, Copy, Debug)]
pub enum DeclTarget {
    Bind {
        name: Name,
        ty: Option<LocalTypeId>,
    },
    /// Even a bare name can denote a projected place through `using`.
    AssignPlace(LocalExprId),
}

#[derive(Clone, Copy, Debug)]
pub enum Initializer {
    Absent,
    Invalid,
    Values(List<LocalExprId>),
    Procedure(LocalProcId),
    Aggregate(LocalAggregateId),
}

/// Parser-issued continuation into the original source or a capture domain.
/// No body, default environment or semantic binding is duplicated here.
#[derive(Clone, Debug)]
pub enum ProcedureBody {
    Braced(jai_parse::BodyRange),
    Arrow {
        expression: SyntaxExpressionRef,
        context: Option<ContextualResult>,
    },
    Absent,
    Invalid(TextRange),
}

impl ProcedureBody {
    pub fn contextual_result(&self) -> Option<(TextRange, ContextualResult)> {
        match *self {
            Self::Arrow {
                expression: SyntaxExpressionRef(span),
                context: Some(context),
            } => Some((span, context)),
            _ => None,
        }
    }
}

#[derive(Debug)]
pub struct Procedure {
    pub params: Box<[Parameter]>,
    pub returns: Box<[ReturnSlot]>,
    pub explicit_returns: bool,
    pub inlining: Inlining,
    pub modifiers: Box<[ProcModifier]>,
    pub body: ProcedureBody,
    pub modify: Option<SyntaxAnchor>,
}

#[derive(Debug)]
pub struct ProcModifier {
    pub kind: DirectiveKind,
    pub spelling: SymId,
    pub range: TextRange,
    /// Expression operands share the declaration modifier representation.
    pub arguments: List<LocalExprId>,
}

#[derive(Debug)]
pub struct Parameter {
    pub bindings: Box<[ParameterBinding]>,
    pub using: bool,
    pub using_only: Option<List<SymId>>,
    pub spread: Option<TypeProcedureSpread>,
    pub ty: Option<LocalTypeId>,
    pub constraint: Option<(PolyRestrictionKind, LocalTypeId)>,
    pub default: Option<LocalExprId>,
    pub inferred: bool,
    pub span: TextRange,
}

#[derive(Clone, Copy, Debug)]
pub struct ParameterBinding {
    pub name: Name,
    pub binder: Option<TypeProcedureBinder>,
}

#[derive(Clone, Copy, Debug)]
pub struct ReturnSlot {
    pub name: Option<Name>,
    pub ty: Option<LocalTypeId>,
    pub default: Option<LocalExprId>,
    pub inferred: bool,
    pub must: bool,
    pub span: TextRange,
}

#[derive(Debug)]
pub struct Aggregate {
    pub kind: TypeSyntaxAggregateKind,
    pub syntax: Option<SyntaxAnchor>,
    pub parameters: Option<LocalTypeId>,
    pub tag: Option<UnionTag>,
    pub backing: Option<LocalTypeId>,
    pub modifiers: List<LocalDirectiveId>,
    /// Notes on the aggregate itself, including trailing notes on a named definition.
    pub notes: Box<[TextRange]>,
    /// Header guard replayed on demand, separate from the member body.
    pub modify: Option<SyntaxAnchor>,
    pub body_range: TextRange,
}

/// Layout controls retained when the member body is lowered separately. The
/// operand belongs to the header fragment, but is evaluated per concrete shape.
#[derive(Clone, Copy, Default, Debug)]
pub struct AggregateLayoutModifiers {
    pub no_padding: bool,
    pub align: Option<DirectiveRef>,
}

impl Aggregate {
    pub fn layout_modifiers(
        &self,
        fragment: &crate::Fragment,
        id: FragmentId,
    ) -> AggregateLayoutModifiers {
        let mut layout = AggregateLayoutModifiers::default();
        for modifier in fragment.list(self.modifiers) {
            match fragment.directive(modifier).kind {
                DirectiveKind::NoPadding => layout.no_padding = true,
                DirectiveKind::Align => {
                    layout.align = Some(DirectiveRef {
                        fragment: id,
                        id: modifier,
                    })
                },
                _ => {},
            }
        }
        layout
    }
}

#[derive(Debug)]
pub struct Using {
    pub form: UsingForm,
    pub operand: UsingOperand,
    pub as_conversion: bool,
    pub union_case: Option<LocalExprId>,
    pub filters: Box<[UsingFilter]>,
}

#[derive(Clone, Copy, Debug)]
pub enum UsingOperand {
    Expr(Option<LocalExprId>),
    /// A named binding owns storage, unlike `using expr;`.
    Declaration(LocalDeclId),
    Import(TextRange),
}

#[derive(Clone, Copy, Debug)]
pub enum UsingFilterValue {
    Names(List<LocalExprId>),
    Constant(Option<LocalExprId>),
    Mapper(Option<LocalExprId>),
    Invalid(TextRange),
    InvalidUtf8(TextRange),
}

#[derive(Clone, Copy, Debug)]
pub struct UsingFilter {
    pub kind: UsingModifierKind,
    pub span: TextRange,
    pub value: UsingFilterValue,
}

/// The syntactic position from which a directive was lowered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DirectivePosition {
    Statement,
    Expression,
    Both,
}

#[derive(Debug)]
pub struct DirectiveUse {
    /// Absent for directives attached as modifiers instead of syntax nodes.
    pub position: Option<DirectivePosition>,
    pub kind: DirectiveKind,
    pub token: LocalTokenId,
    pub span: TextRange,
    pub arguments: List<LocalExprId>,
    pub raw_arguments: Box<[TextRange]>,
    pub modifiers: Box<[DirectiveModifier]>,
    pub payload: DirectivePayload,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DirectiveModifier {
    pub name: SymId,
    pub argument: Option<SymId>,
    pub span: TextRange,
}

#[derive(Debug)]
pub enum DirectivePayload {
    None,
    Body(SyntaxAnchor),
    /// A replayed module request. Discovery neither resolves nor opens it.
    Module(Box<crate::ModuleDirectiveSite>),
    Run {
        host: bool,
        stallable: bool,
        body: Option<SyntaxAnchor>,
    },
    InvalidRunModifier(TextRange),
    Insert {
        value: InsertValue,
        scope: Result<InsertScope<LocalExprId>, TextRange>,
        options: Box<[(DirectiveInsertOptionKind, LocalExprId)]>,
    },
    Context {
        name: Name,
        kind: DeclKind,
        declaration: SyntaxAnchor,
        initialized: bool,
    },
}

/// The scope modifier before selection of a concrete lexical origin.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum InsertScope<T> {
    Operand,
    Insertion,
    Target(T),
}

#[derive(Clone, Copy, Debug)]
pub enum InsertValue {
    Invalid,
    Expression(Option<LocalExprId>),
    /// A typed body introduced by the directive itself.
    Generator,
    /// A procedure operand. Local insertions permit this spelling too.
    Procedure,
}

#[derive(Clone, Copy, Debug)]
pub struct UnionTag {
    pub name: Name,
    pub ty: Option<LocalTypeId>,
    pub default: Option<LocalExprId>,
}
