//! Flat syntax storage. The typed node views are the parser/consumer boundary;
//! fixed fields stay inline, while homogeneous lists and wide records share a
//! side buffer. All handles are tree-local unless documented as token handles.

use std::fmt;
use std::num::NonZeroUsize;

use jai_base::{Inlining, TextRange};
use jai_core::index::optional;
use jai_core::{Diag, ExtraBuf, ExtraList, ExtraRecord, ExtraRef, IndexVec, define_index};

use crate::{TokenId, TokenKind, TokenStream};

define_index!(pub struct NodeId, unordered);

/// Admission accepts only a literal path and diagnoses every argument
/// group, even when the path is invalid. Editable syntax also represents
/// the call that computes a nonliteral path.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ModulePathMode {
    Literal,
    Expression,
}

/// A parameter list after a module path. Its range excludes the callee;
/// `call` is the enclosing syntax occurrence, not a second procedure.
#[derive(Clone, Copy, Debug)]
pub struct ModuleGroupSyntax {
    pub call: NodeId,
    pub arguments: Nodes,
    pub range: TextRange,
}

pub struct Nodes(Option<ExtraList<NodeId>>);
impl Copy for Nodes {}
impl Clone for Nodes {
    fn clone(&self) -> Self {
        *self
    }
}
impl fmt::Debug for Nodes {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_empty() {
            out.write_str("[]")
        } else {
            write!(out, "list@{}", self.pack())
        }
    }
}
impl Nodes {
    pub const EMPTY: Self = Self(None);
    pub const fn is_empty(self) -> bool {
        self.0.is_none()
    }
    fn pack(self) -> u32 {
        ExtraList::to_packed(self.0)
    }
    fn unpack(raw: u32) -> Self {
        Self(ExtraList::from_packed(raw))
    }
}

/// The exact delimiter pair in the original `Lexed` input. Reuse this in
/// `parse_body_range` rather than slicing/re-lexing source bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BodyRange {
    pub(crate) open: TokenId,
    pub(crate) close: TokenId,
}
impl BodyRange {
    pub fn open(self) -> TokenId {
        self.open
    }
    pub fn close(self) -> TokenId {
        self.close
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum DeclForm {
    Constant,
    Inferred,
    /// A final `=` assigns unmarked targets; explicit `:` targets declare.
    Mixed,
    Typed,
    TypedConstant,
    TypedInitialized,
    Parameter,
    Return,
}

/// Authored cast modes. Declaration order is retained by the Code wire format.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[repr(u8)]
pub enum CastMode {
    Checked,
    Unchecked,
    Truncate,
    Force,
}

impl CastMode {
    /// A named modifier as written after the comma, irrespective of ASCII case.
    pub fn from_modifier(text: &[u8]) -> Option<Self> {
        [Self::Unchecked, Self::Truncate, Self::Force]
            .into_iter()
            .find(|mode| text.eq_ignore_ascii_case(mode.modifier().as_bytes()))
    }

    /// Canonical modifier name. The default checked mode has no modifier.
    pub const fn modifier(self) -> &'static str {
        match self {
            Self::Checked => "",
            Self::Unchecked => "no_check",
            Self::Truncate => "trunc",
            Self::Force => "force",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ProcForm {
    Procedure,
    Arrow,
    Signature,
    /// A typed directive body (`#run -> T { ... }`, `#insert -> T { ... }`),
    /// not an expression supplying a procedure value as the operand.
    DirectiveBody,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ArrayForm {
    Fixed,
    Slice,
    Dynamic,
    ManyPointer,
    Bare,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum BraceForm {
    Struct,
    Array,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum TargetMode {
    Declare,
    Assign,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum OperatorName {
    Token(TokenKind),
    Index,
    IndexAssign,
    PointerIndex,
}

macro_rules! record {
    ($name:ident { $($field:ident: $ty:ty),+ $(,)? }) => {
        #[derive(Clone, Copy, Debug)]
        pub struct $name { $(pub $field: $ty),+ }
        impl ExtraRecord for $name {
            const WORDS: NonZeroUsize =
                NonZeroUsize::new([$(stringify!($field)),+].len()).unwrap();
            fn encode(&self, out: &mut [u32]) {
                let Self { $($field),+ } = *self;
                out.copy_from_slice(&[$(Word::pack($field)),+]);
            }
            fn decode(words: &[u32]) -> Self {
                let &[$($field),+] = words else { unreachable!("syntax record width") };
                Self { $($field: Word::unpack($field)),+ }
            }
        }
    }
}

trait Word: Sized {
    fn pack(self) -> u32;
    fn unpack(raw: u32) -> Self;
}
impl Word for Nodes {
    fn pack(self) -> u32 {
        self.pack()
    }
    fn unpack(raw: u32) -> Self {
        Self::unpack(raw)
    }
}
impl<I: optional::Handle> Word for Option<I> {
    fn pack(self) -> u32 {
        optional::pack(self)
    }
    fn unpack(raw: u32) -> Self {
        optional::unpack(raw)
    }
}
impl Word for NodeId {
    fn pack(self) -> u32 {
        self.to_u32()
    }
    fn unpack(raw: u32) -> Self {
        Self::from_u32(raw)
    }
}
impl Word for TokenId {
    fn pack(self) -> u32 {
        self.to_u32()
    }
    fn unpack(raw: u32) -> Self {
        Self::from_u32(raw)
    }
}
impl Word for bool {
    fn pack(self) -> u32 {
        u32::from(self)
    }
    fn unpack(raw: u32) -> Self {
        raw != 0
    }
}

record!(DeclSyntax { targets: Nodes, ty: Option<NodeId>, values: Nodes, notes: Nodes, modifiers: Nodes });
record!(ProcSyntax { params: Nodes, results: Nodes, modifiers: Nodes, body: Option<NodeId>, explicit_results: bool });
record!(IfSyntax { condition: NodeId, yes: Option<NodeId>, no: Option<NodeId>, exhaustive: bool, is_switch: bool });
record!(WhileSyntax { label: Option<NodeId>, condition: NodeId, body: NodeId });
record!(ForSyntax {
    bindings: Nodes,
    iteration: NodeId,
    body: NodeId,
    pointer: bool,
    reverse: bool,
    selector: Option<NodeId>,
    pointer_when: Option<NodeId>,
    reverse_when: Option<NodeId>,
    modifiers: Nodes
});
record!(AsmSyntax { head: TokenId, features: Nodes, body: Option<TokenId> });
record!(UnionSyntax { tag: Option<NodeId>, params: Nodes, modifiers: Nodes, body: NodeId });

// Rust's primitive-repr enum lets small discriminants share the tag's word.
// A repr(C) outer row pins alignment without unsafe casts or a second dispatch.
macro_rules! nodes {
    ($($case:ident $({ $($field:ident: $ty:ty),+ $(,)? })?),* $(,)?;
     $($wide:ident { $([$flag:ident: $flag_ty:ty])* $data:ident => $record:ty }),* $(,)?) => {
        #[derive(Clone, Copy)]
        #[repr(C)]
        pub struct Node(Storage);
        #[derive(Clone, Copy)]
        #[repr(u8)]
        enum Storage {
            $($case $({ $($field: $ty),+ })?),*,
            $($wide { $($flag: $flag_ty, )* $data: ExtraRef<$record> }),*
        }
        #[derive(Clone, Copy, Debug)]
        pub enum NodeView {
            $($case $({ $($field: $ty),+ })?),*,
            $($wide { $($flag: $flag_ty, )* $data: $record }),*
        }
        impl Node {
            fn encode(view: NodeView, side: &mut ExtraBuf) -> Self {
                Self(match view {
                    $(NodeView::$case $({ $($field),+ })? => Storage::$case $({ $($field),+ })?),*,
                    $(NodeView::$wide { $($flag, )* $data } => Storage::$wide { $($flag, )* $data: side.push_record(&$data) }),*
                })
            }
            fn view(self, side: &ExtraBuf) -> NodeView {
                match self.0 {
                    $(Storage::$case $({ $($field),+ })? => NodeView::$case $({ $($field),+ })?),*,
                    $(Storage::$wide { $($flag, )* $data } => NodeView::$wide { $($flag, )* $data: side.record($data) }),*
                }
            }
        }
    }
}

nodes! {
    Missing, Error, Omitted,
    File { items: Nodes },
    Block { items: Nodes },
    DeferredBody { range: BodyRange },
    Name { token: TokenId, backticks: u8 },
    Literal { token: TokenId },
    StringSequence { segments: Nodes },
    Uninitialized { token: TokenId },
    // Payload is the first punctuation token of the raw suffix, if any.
    // Its end is the end of the note span; it has no expression children.
    Note { token: TokenId, payload: Option<TokenId> },
    Group { inner: NodeId },
    Unary { op: TokenKind, value: NodeId },
    Binary { op: TokenKind, left: NodeId, right: NodeId },
    PolyRestriction { interface: bool, binder: NodeId, constraint: NodeId },
    InsertControl { token: TokenId, value: NodeId },
    Member { base: Option<NodeId>, name: TokenId },
    DynamicMember { base: Option<NodeId>, selector: NodeId },
    OperatorName { operator: OperatorName },
    OperatorMember { base: NodeId, name: NodeId },
    Call { inlining: Inlining, callee: NodeId, arguments: Nodes },
    ContextArgument { value: NodeId },
    Index { base: NodeId, indices: Nodes },
    Brace { form: BraceForm, ty: Option<NodeId>, values: Nodes },
    BareBrace { literal: bool, body: NodeId, entries: Nodes },
    Cast { mode: CastMode, ty: Option<NodeId>, value: NodeId },
    ArrayType { form: ArrayForm, extent: Option<NodeId>, element: Option<NodeId> },
    TaggedField { tag: NodeId, field: NodeId },
    ExprStatement { values: Nodes },
    // A type written on the target itself, as in `a: T, b: U`, stays
    // with its binder. Shared and trailing types live on DeclSyntax.
    Target { mode: TargetMode, place: NodeId, ty: Option<NodeId> },
    // Per-target annotations in a declaration, in target order. A shared
    // annotation is stored as the type node itself, without a list wrapper.
    TypeList { types: Nodes },
    Assignment { op: TokenKind, targets: Nodes, values: Nodes },
    Control { keyword: TokenKind, arguments: Nodes, body: Option<NodeId> },
    Directive { token: TokenId, values: Nodes },
    UsingConstant { modifier: NodeId, value: NodeId },
    Using { filters: Nodes, target: NodeId };
    Declaration { [form: DeclForm] declaration => DeclSyntax },
    Procedure { [form: ProcForm] [inlining: Inlining] signature => ProcSyntax },
    Conditional { [keyword: TokenKind] branches => IfSyntax },
    ForLoop { parts => ForSyntax },
    WhileLoop { parts => WhileSyntax },
    Aggregate { [keyword: TokenKind] parts => UnionSyntax },
    Asm { parts => AsmSyntax }
}

const _: () = assert!(size_of::<Node>() == 12);

/// Only malformed trees own diagnostic storage. Declarations are completed
/// in increasing node order, even when one declaration encloses another.
#[derive(Default)]
struct Recovery {
    diagnostics: Vec<Diag>,
    deferred: Vec<TextRange>,
    declarations: Vec<(NodeId, Cause)>,
}

enum Cause {
    Syntax(usize),
    Lexical(usize),
}

pub struct SyntaxTree {
    nodes: IndexVec<NodeId, Node>,
    spans: IndexVec<NodeId, TextRange>,
    extra: ExtraBuf,
    recovery: Option<Box<Recovery>>,
    pub(crate) root: NodeId,
}

impl SyntaxTree {
    /// The authored file items. A tree obtained by replaying a body has no file root.
    pub fn file_items(
        &self,
    ) -> Option<impl ExactSizeIterator<Item = NodeId> + DoubleEndedIterator + '_> {
        let NodeView::File { items } = self.node(self.root) else {
            return None;
        };
        Some(self.list(items))
    }

    pub fn root(&self) -> NodeId {
        self.root
    }
    pub fn node(&self, id: NodeId) -> NodeView {
        self.nodes[id].view(&self.extra)
    }
    /// Authored notes on a binding in source order. A named aggregate may
    /// carry notes before its body as well as after the declaration. Each
    /// note spans its complete payload, not just the leading name token.
    pub fn declaration_notes(&self, declaration: DeclSyntax) -> impl Iterator<Item = NodeId> + '_ {
        let mut values = self.list(declaration.values);
        let leading = match (values.next(), values.next()) {
            (Some(value), None) => match self.node(value) {
                NodeView::Aggregate { parts, .. } => parts.modifiers,
                _ => Nodes::EMPTY,
            },
            _ => Nodes::EMPTY,
        };
        self.list(leading)
            .chain(self.list(declaration.notes))
            .filter(|&id| matches!(self.node(id), NodeView::Note { .. }))
    }

    /// Split `#module_parameters` into authored formal groups and the optional
    /// common-code block. An empty group still occupies its written position.
    pub fn module_parameter_parts(
        &self,
        values: Nodes,
    ) -> (impl Iterator<Item = (NodeId, Nodes)> + '_, Option<NodeId>) {
        let groups = self.list(values).filter_map(|id| match self.node(id) {
            NodeView::ExprStatement { values } => Some((id, values)),
            _ => None,
        });
        let common = self
            .list(values)
            .next_back()
            .filter(|&id| matches!(self.node(id), NodeView::Block { .. }));
        (groups, common)
    }

    /// Separate a module operand from its parameter groups in written order:
    /// the first group contains instance arguments and the second program
    /// arguments. Keep extra groups for the consumer's diagnostics.
    pub fn module_operand(
        &self,
        mut path: Option<NodeId>,
        mode: ModulePathMode,
    ) -> (
        Option<NodeId>,
        impl ExactSizeIterator<Item = ModuleGroupSyntax> + use<>,
    ) {
        let mut groups = smallvec::SmallVec::<[_; 2]>::new();
        while let Some(call) = path
            && let NodeView::Call {
                callee, arguments, ..
            } = self.node(call)
        {
            groups.push(ModuleGroupSyntax {
                call,
                arguments,
                range: TextRange {
                    start: self.span(callee).end,
                    end: self.span(call).end,
                },
            });
            path = Some(callee);
        }
        // In `make_name(7)(Amount=8)()` the innermost call owns its
        // callee and arguments. Only the two suffixes are parameter lists.
        // A literal or explicitly grouped path already supplies its value.
        if mode == ModulePathMode::Expression
            && let Some(head) = path
            && !matches!(
                self.node(head),
                NodeView::Literal { .. } | NodeView::StringSequence { .. } | NodeView::Group { .. }
            )
            && let Some(first) = groups.pop()
        {
            path = Some(first.call);
        }
        (path, groups.into_iter().rev())
    }

    /// Split the optional modifier from the value of a `push_context` control.
    /// Only a comma introduces a modifier; `defer_pop` alone can name a value.
    /// Retain the written name even when its meaning is unknown (e.g. in #if).
    pub fn push_context_parts(
        &self,
        tokens: &crate::TokenStream,
        id: NodeId,
        arguments: Nodes,
    ) -> (Option<NodeId>, Option<NodeId>) {
        let mut args = self.list(arguments);
        let mode = tokens
            .ids_in(self.span(id))
            .nth(1)
            .filter(|&token| tokens.kind(token) == TokenKind::Comma)
            .and_then(|_| args.next());
        (mode, args.next())
    }

    /// Resolve a declaration target into its place, binding mode and any
    /// inline annotation. A trailing type or type list belongs to DeclSyntax.
    pub fn declaration_target(
        &self,
        id: NodeId,
        form: DeclForm,
    ) -> (NodeId, TargetMode, Option<NodeId>) {
        match self.node(id) {
            NodeView::Target { mode, place, ty } => (place, mode, ty),
            _ if form == DeclForm::Mixed => (id, TargetMode::Assign, None),
            _ => (id, TargetMode::Declare, None),
        }
    }
    pub fn span(&self, id: NodeId) -> TextRange {
        self.spans[id]
    }
    pub fn diagnostics(&self) -> &[Diag] {
        self.recovery.as_ref().map_or(&[], |r| &r.diagnostics)
    }
    pub(crate) fn report(&mut self, diag: Diag) -> &mut Diag {
        self.recovery
            .get_or_insert_default()
            .diagnostics
            .push_mut(diag)
    }
    pub(crate) fn defer_lexical(&mut self, span: TextRange, tokens: &TokenStream) {
        // Body skips are disjoint and ordered. Don't store ranges without
        // errors, even in a file with many other invalid tokens.
        if self.lexical_error(tokens, span).is_some() {
            self.recovery.get_or_insert_default().deferred.push(span);
        }
    }
    pub(crate) fn lexical_error(&self, tokens: &TokenStream, mut span: TextRange) -> Option<usize> {
        let deferred = self
            .recovery
            .as_ref()
            .map_or(&[][..], |r| r.deferred.as_slice());
        while let Some((at, byte)) = tokens.first_issue(span) {
            // Skip the entire nested product, not each one of its errors.
            let index = deferred.partition_point(|r| r.end <= byte);
            match deferred.get(index) {
                Some(r) if r.start <= byte => span.start = r.end,
                _ => return Some(at),
            }
        }
        None
    }
    pub(crate) fn finish_item(&mut self, item: NodeId, first: usize, tokens: &TokenStream) {
        let binding = match self.node(item) {
            NodeView::Declaration { .. } => item,
            NodeView::Using { target, .. }
                if matches!(self.node(target), NodeView::Declaration { .. }) =>
            {
                target
            },
            _ => return,
        };
        let cause = if first < self.diagnostics().len() {
            // Parser errors can point just beyond the item (at the next token).
            Cause::Syntax(first)
        } else {
            // A lexical error is inside its token. Include the whole item
            // (including using filters), never the next item's first token.
            let Some(at) = self.lexical_error(tokens, self.span(item)) else {
                return;
            };
            Cause::Lexical(at)
        };
        let recovery = self.recovery.get_or_insert_default();
        debug_assert!(
            recovery
                .declarations
                .last()
                .is_none_or(|(prev, _)| prev.index() < binding.index())
        );
        recovery.declarations.push((binding, cause));
    }
    pub(crate) fn declaration_error<'a>(
        &'a self,
        id: NodeId,
        issues: &'a [Diag],
    ) -> Option<&'a Diag> {
        let recovery = self.recovery.as_ref()?;
        let at = recovery
            .declarations
            .binary_search_by_key(&id.index(), |(node, _)| node.index())
            .ok()?;
        Some(match recovery.declarations[at].1 {
            Cause::Syntax(index) => &recovery.diagnostics[index],
            Cause::Lexical(index) => &issues[index],
        })
    }
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }
    pub fn nodes(&self) -> impl ExactSizeIterator<Item = (NodeId, NodeView)> + '_ {
        self.nodes
            .iter_enumerated()
            .map(|(id, node)| (id, node.view(&self.extra)))
    }
    pub fn list(
        &self,
        list: Nodes,
    ) -> impl ExactSizeIterator<Item = NodeId> + DoubleEndedIterator + '_ {
        self.extra.list(list.0)
    }

    pub(crate) fn new() -> Self {
        Self {
            nodes: IndexVec::new(),
            spans: IndexVec::new(),
            extra: ExtraBuf::new(),
            recovery: None,
            root: NodeId::from_u32(0),
        }
    }
    pub(crate) fn push(&mut self, view: NodeView, span: TextRange) -> NodeId {
        let node = self.nodes.push(Node::encode(view, &mut self.extra));
        self.spans.push(span);
        node
    }
    /// Finish an explicit request after parsing the entire postfix chain.
    /// Stop at its outermost call, never a call in an argument or index.
    /// For `inline (f())` the group owns the spelling (`start` is `None`):
    /// inner spans stay balanced, and only a call can justify the group.
    /// Returns the previous request, or `None` if there is no target.
    pub(crate) fn request_inlining(
        &mut self,
        mut id: NodeId,
        start: Option<u32>,
        request: Inlining,
    ) -> Option<Inlining> {
        loop {
            let base = match &mut self.nodes[id].0 {
                Storage::Procedure { .. } if start.is_none() => return None,
                Storage::Call { inlining, .. } | Storage::Procedure { inlining, .. } => {
                    if let Some(start) = start {
                        self.spans[id].start = start;
                    }
                    let previous = *inlining;
                    if previous == Inlining::Automatic {
                        *inlining = request;
                    }
                    return Some(previous);
                },
                Storage::Member {
                    base: Some(base), ..
                }
                | Storage::DynamicMember {
                    base: Some(base), ..
                }
                | Storage::OperatorMember { base, .. }
                | Storage::Index { base, .. } => *base,
                Storage::Cast { value, .. } if self.spans[*value].start == self.spans[id].start => {
                    *value
                },
                Storage::Group { inner } if start.is_none() => *inner,
                _ => return None,
            };
            if let Some(start) = start {
                self.spans[id].start = start;
            }
            id = base;
        }
    }
    pub(crate) fn push_list(&mut self, ids: &[NodeId]) -> Nodes {
        Nodes(self.extra.push_list(ids))
    }
}
