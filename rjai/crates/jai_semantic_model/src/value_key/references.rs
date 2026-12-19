use std::sync::Arc;

use jai_codetree::{CodeGraphRevisionIdentity, CodeNodeId};
use num_bigint::BigInt;

use super::{AllocationIdentity, AllocationReferenceKey};
use crate::{
    ExecutableCallableIdentity, ExecutableProviderDeclaration, ExecutableSignature,
    ResolvedLibraryRequest, SelectedForeignProvider, TypeInfoSource,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CodeReferenceKind {
    Code,
    Node,
}

/// Exact immutable published Code identity; the graph pins stay with its owner.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CodeReferenceKey {
    pub graph: CodeGraphRevisionIdentity,
    pub node: CodeNodeId,
    pub kind: CodeReferenceKind,
}

/// Source-selected foreign identity without loader or execution authority.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ForeignProcedureKey {
    pub declaration: ExecutableProviderDeclaration,
    pub definition: crate::LogicalDeclarationId,
    pub signature: ExecutableSignature,
    pub library_declaration: ExecutableProviderDeclaration,
    pub library: ResolvedLibraryRequest,
    pub symbol: Arc<str>,
}

impl From<&SelectedForeignProvider> for ForeignProcedureKey {
    fn from(provider: &SelectedForeignProvider) -> Self {
        Self {
            declaration: provider.declaration(),
            definition: provider.definition(),
            signature: provider.signature().clone(),
            library_declaration: provider.library().declaration(),
            library: provider.library().identity().clone(),
            symbol: Arc::clone(provider.symbol()),
        }
    }
}

/// Interpretation carried by a normalized value, never recovered from its bits.
/// Type_Info recognition belongs to the original frozen metadata owner.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ReferenceValueKey {
    Null,
    Storage(AllocationReferenceKey),
    Procedure(ExecutableCallableIdentity),
    /// A native callback entry belongs to its original execution lease,
    /// even when another program contains the same source callable.
    NativeCallback {
        entry: AllocationIdentity,
        callable: ExecutableCallableIdentity,
    },
    ForeignProcedure(ForeignProcedureKey),
    Code(CodeReferenceKey),
    Type(TypeInfoSource),
    TypeInfo(TypeInfoSource),
    AnyWitness(TypeInfoSource),
    Absolute(BigInt),
}
