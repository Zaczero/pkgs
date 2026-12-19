//! Owner-issued lexical scopes, hygiene contexts, and source-use values.

use std::hash::{Hash, Hasher};
use std::sync::Arc;

use jai_base::{
    DiagnosticSourceSpan, FileId, SourceCoordinateContext, SourceIssuanceId, SourceOwnerIdentity,
    SourceProjectionError, TextRange, TicketSource, UnitId,
};
use jai_codetree::CodeSemanticOwner;

use crate::SemanticStoreOwnerId;

static NEXT_SOURCE_ORDINAL_DOMAIN: TicketSource = TicketSource::new();

/// One issued ordinal in a source owner's occurrence domain.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SourceOrdinal {
    domain: u64,
    ordinal: u64,
}

/// Issues source ordinals without exposing their numeric construction.
#[derive(Clone, Debug)]
pub struct SourceOrdinalIssuer {
    domain: u64,
    next: Arc<TicketSource>,
}

impl Default for SourceOrdinalIssuer {
    fn default() -> Self {
        let domain = NEXT_SOURCE_ORDINAL_DOMAIN
            .try_issue()
            .expect("source occurrence domains exhausted")
            .get();
        Self {
            domain,
            next: Arc::default(),
        }
    }
}

impl SourceOrdinalIssuer {
    /// Issue the next ordinal in this owner's domain.
    pub fn issue(&self) -> SourceOrdinal {
        let ordinal = self
            .next
            .try_issue()
            .expect("source occurrence ordinals exhausted")
            .get()
            - 1;
        SourceOrdinal {
            domain: self.domain,
            ordinal,
        }
    }
}

/// Owner-issued identity of one lexical scope within its source file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LogicalScopeId(SourceOrdinal);

/// Scope identity cursor used by the HIR scope table.
#[derive(Clone, Debug, Default)]
pub struct ScopeIdentityIssuer(SourceOrdinalIssuer);

impl ScopeIdentityIssuer {
    /// Issue a logical scope id from this source owner's identity domain.
    pub fn issue(&mut self) -> LogicalScopeId {
        LogicalScopeId(self.0.issue())
    }
}

/// A lexical scope qualified by the source unit and file that issued it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LogicalScopeIdentity {
    source: SourceOwnerIdentity<UnitId>,
    file: FileId,
    scope: LogicalScopeId,
}

impl LogicalScopeIdentity {
    /// Qualify an issued scope ordinal with its source owner.
    pub const fn from_issued_scope(
        source: SourceOwnerIdentity<UnitId>,
        file: FileId,
        scope: LogicalScopeId,
    ) -> Self {
        Self {
            source,
            file,
            scope,
        }
    }

    /// The source ownership domain that issued this lexical scope.
    pub const fn source_owner(self) -> SourceOwnerIdentity<UnitId> {
        self.source
    }

    /// The source unit, present only after instance selection.
    pub const fn unit(self) -> Option<UnitId> {
        self.source.instance()
    }

    /// The source file that issued this lexical scope.
    pub const fn file(self) -> FileId {
        self.file
    }

    /// The issuer's scope ordinal within this identity's source and file.
    pub const fn issued_scope_id(self) -> LogicalScopeId {
        self.scope
    }
}

/// Owner-issued identity of one syntax hygiene or captured-binding context.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LogicalSyntaxContextId(SourceOrdinal);

/// Ephemeral authority for the admitted image that interprets a hygiene birth.
///
/// This identity selects an immutable source image during projection. It is
/// not a portable lookup key and must not be serialized into generated output.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HygieneSourceImage {
    store_owner: SemanticStoreOwnerId,
    code_owner: CodeSemanticOwner,
    issuance: SourceIssuanceId,
}

impl HygieneSourceImage {
    /// Bind the exact semantic store, Code source, and admitted source issuance.
    pub fn issued_for(
        store_owner: SemanticStoreOwnerId,
        code_owner: CodeSemanticOwner,
        issuance: SourceIssuanceId,
    ) -> Self {
        Self {
            store_owner,
            code_owner,
            issuance,
        }
    }

    /// Semantic store that admitted the context's source image.
    pub const fn store_owner(self) -> SemanticStoreOwnerId {
        self.store_owner
    }

    /// Code source identity of the image that interprets the context birth.
    pub const fn code_owner(self) -> CodeSemanticOwner {
        self.code_owner
    }

    /// Exact HIR source occurrence within that source identity.
    pub const fn issuance(self) -> SourceIssuanceId {
        self.issuance
    }
}

/// Syntax-context identity cursor used by one HIR source owner.
#[derive(Clone, Debug, Default)]
pub struct SyntaxContextIdentityIssuer(SourceOrdinalIssuer);

impl SyntaxContextIdentityIssuer {
    /// Issue the next logical syntax-context identity.
    pub fn issue(&self) -> LogicalSyntaxContextId {
        LogicalSyntaxContextId(self.0.issue())
    }
}

/// Stable source-order position in one admitted source domain.
///
/// The file and ordering path are issued together by source-coordinate
/// admission. There is no constructor from a file and byte offset.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LookupPosition {
    file: FileId,
    path: Box<[u32]>,
}

impl LookupPosition {
    /// The source file that owns this ordering path.
    pub fn file(&self) -> FileId {
        self.file
    }

    /// The stable ordering path within `file`.
    pub fn path(&self) -> &[u32] {
        &self.path
    }
}

/// Provenance for one source occurrence, retained independently of its
/// diagnostic projection.
///
/// Equality, ordering, and hashing include only the lookup inputs:
/// owner-qualified scope, logical hygiene context, and stable position. A
/// transformation may rebind the scope independently of the retained source
/// position. The source-issuance token below authenticates which immutable
/// image interprets the context; it is not part of lookup identity or output.
#[derive(Clone, Debug)]
pub struct SourceUse {
    scope: LogicalScopeIdentity,
    syntax_context: LogicalSyntaxContextId,
    /// Exact admitted source image that owns the context's parser/generated birth.
    ///
    /// This routing authority is deliberately excluded from equality and hashing.
    hygiene_owner: Option<HygieneSourceImage>,
    position: LookupPosition,
    diagnostic_origin: DiagnosticSourceSpan,
}

impl SourceUse {
    /// The owner-qualified lexical scope used to resolve this occurrence.
    pub fn scope(&self) -> LogicalScopeIdentity {
        self.scope
    }

    /// The owner-issued hygiene or captured-binding context.
    pub fn syntax_context(&self) -> LogicalSyntaxContextId {
        self.syntax_context
    }

    /// Source-image issuance that owns the selected hygiene context.
    ///
    /// `None` is available only to standalone coordinate cursors that do not
    /// have an admitted HIR context owner; admitted HIR issuance supplies it.
    pub fn hygiene_owner(&self) -> Option<HygieneSourceImage> {
        self.hygiene_owner
    }

    /// The stable source-order position of the retained syntax occurrence.
    pub fn position(&self) -> &LookupPosition {
        &self.position
    }

    /// The retained diagnostic origin of this source occurrence.
    pub fn diagnostic_origin(&self) -> &DiagnosticSourceSpan {
        &self.diagnostic_origin
    }
}

impl PartialEq for SourceUse {
    fn eq(&self, other: &Self) -> bool {
        (self.scope, self.syntax_context, &self.position)
            == (other.scope, other.syntax_context, &other.position)
    }
}

impl Eq for SourceUse {}

impl PartialOrd for SourceUse {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SourceUse {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.scope, self.syntax_context, &self.position).cmp(&(
            other.scope,
            other.syntax_context,
            &other.position,
        ))
    }
}

impl Hash for SourceUse {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.scope.hash(state);
        self.syntax_context.hash(state);
        self.position.hash(state);
    }
}

/// Explicit logical scope and hygiene relationship for a transformed use.
#[derive(Clone, Copy, Debug)]
pub struct SourceUseRelationship {
    scope: LogicalScopeIdentity,
    syntax_context: LogicalSyntaxContextId,
    hygiene_owner: Option<HygieneSourceImage>,
}

impl PartialEq for SourceUseRelationship {
    fn eq(&self, other: &Self) -> bool {
        (self.scope, self.syntax_context) == (other.scope, other.syntax_context)
    }
}

impl Eq for SourceUseRelationship {}

impl PartialOrd for SourceUseRelationship {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SourceUseRelationship {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.scope, self.syntax_context).cmp(&(other.scope, other.syntax_context))
    }
}

impl Hash for SourceUseRelationship {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.scope.hash(state);
        self.syntax_context.hash(state);
    }
}

impl SourceUseRelationship {
    /// Bind owner-issued lexical identities into a transformation relationship.
    pub fn from_issued(
        scope: LogicalScopeIdentity,
        syntax_context: LogicalSyntaxContextId,
    ) -> Self {
        Self {
            scope,
            syntax_context,
            hygiene_owner: None,
        }
    }

    /// Bind a transformed relationship to the admitted image that issued its context.
    pub fn from_issued_with_hygiene_owner(
        scope: LogicalScopeIdentity,
        syntax_context: LogicalSyntaxContextId,
        hygiene_owner: HygieneSourceImage,
    ) -> Self {
        Self {
            scope,
            syntax_context,
            hygiene_owner: Some(hygiene_owner),
        }
    }

    /// Retain the hygiene-image authority of an existing source use.
    pub fn from_source_use(scope: LogicalScopeIdentity, source_use: &SourceUse) -> Self {
        Self {
            scope,
            syntax_context: source_use.syntax_context,
            hygiene_owner: source_use.hygiene_owner,
        }
    }

    /// The logical scope selected by the transformation's source owner.
    pub fn scope(self) -> LogicalScopeIdentity {
        self.scope
    }

    /// The logical hygiene context selected by the transformation's source owner.
    pub fn syntax_context(self) -> LogicalSyntaxContextId {
        self.syntax_context
    }

    /// The source image that owns this relationship's hygiene context.
    pub fn hygiene_owner(self) -> Option<HygieneSourceImage> {
        self.hygiene_owner
    }
}

/// Where within a source occurrence its lexical contribution takes effect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceUseOrder {
    /// At the beginning of the occurrence.
    Start,
    /// At the last byte (or the only point of an empty range), inside its source fragment.
    End,
}

/// Coordinate-bound issuance cursor for SourceUse values.
///
/// Callers cannot construct a SourceUse or LookupPosition directly; the cursor
/// fixes the source-coordinate owner before issuing any occurrence.
pub struct SourceUseCursor<'source> {
    coordinates: &'source SourceCoordinateContext,
}

impl<'source> SourceUseCursor<'source> {
    /// Bind issuance to one admitted source-coordinate image.
    pub fn new(coordinates: &'source SourceCoordinateContext) -> Self {
        Self { coordinates }
    }

    /// Issue a stable position at a point in this source-coordinate image.
    ///
    /// This supplies position provenance for source constructs without an
    /// expression or lookup scope. Copied and generated positions follow the
    /// same coordinate projection as ordinary source uses.
    ///
    /// # Errors
    ///
    /// Returns the source projection failure when the point is unavailable.
    pub fn position_at(&self, offset: u32) -> Result<LookupPosition, SourceProjectionError> {
        let (file, path) = self.coordinates.ordering_path(TextRange {
            start: offset,
            end: offset,
        })?;
        Ok(LookupPosition {
            file,
            path: path.into_boxed_slice(),
        })
    }

    /// Issue a source use at an admitted range under the supplied logical role.
    ///
    /// # Errors
    ///
    /// Returns the source projection failure when the range or its point
    /// ordering path is unavailable in this source image.
    pub fn issue(
        &self,
        relationship: SourceUseRelationship,
        range: TextRange,
    ) -> Result<SourceUse, SourceProjectionError> {
        self.issue_ordered(relationship, range, SourceUseOrder::Start)
    }

    /// Issue a use ordered at the selected edge of its diagnostic range.
    ///
    /// # Errors
    ///
    /// Returns the projection failure when either coordinate is unavailable.
    pub fn issue_ordered(
        &self,
        relationship: SourceUseRelationship,
        range: TextRange,
        order: SourceUseOrder,
    ) -> Result<SourceUse, SourceProjectionError> {
        let position = self.position_at(match order {
            SourceUseOrder::Start => range.start,
            SourceUseOrder::End => range.end.saturating_sub(1).max(range.start),
        })?;
        let diagnostic_origin = self.coordinates.materialized_range(range)?.primary;
        Ok(SourceUse {
            scope: relationship.scope,
            syntax_context: relationship.syntax_context,
            hygiene_owner: relationship.hygiene_owner,
            position,
            diagnostic_origin,
        })
    }

    /// Reissue an existing occurrence with an explicit transformed role.
    ///
    /// The new scope and hygiene context may belong to another source owner;
    /// the original ordering position and diagnostic origin are retained.
    pub fn transformed(source_use: &SourceUse, relationship: SourceUseRelationship) -> SourceUse {
        SourceUse {
            scope: relationship.scope,
            syntax_context: relationship.syntax_context,
            hygiene_owner: relationship.hygiene_owner.or_else(|| {
                (relationship.syntax_context == source_use.syntax_context)
                    .then_some(source_use.hygiene_owner)
                    .flatten()
            }),
            position: source_use.position.clone(),
            diagnostic_origin: source_use.diagnostic_origin.clone(),
        }
    }
}
