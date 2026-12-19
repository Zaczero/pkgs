//! Source identity and authored placement retained in executable field records.
use jai_base::TextRange;

/// Opaque declaration identity supplied by the compiler frontend.
///
/// Standalone source lowering has no HIR owner and leaves this absent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SourceDeclarationOwner(pub u32);

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SourceAggregateLayout {
    pub range: TextRange,
    pub value_range: Option<TextRange>,
    /// Source member path retained until aggregate member types and `using`
    /// edges are available for semantic resolution.
    pub anchor: Option<crate::SourceAggregateMemberPath>,
    /// HIR-selected direct owner. The path spelling stays intact while the
    /// body owner maps this identity to the active cut's field ordinal.
    pub anchor_declaration: Option<SourceDeclarationOwner>,
    pub overlay: bool,
}
