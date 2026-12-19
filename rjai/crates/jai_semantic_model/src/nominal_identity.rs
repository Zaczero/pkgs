//! Exact source birth identity for nominal definitions and private source shells.

use std::num::NonZeroU64;

use jai_base::{InstanceSourceOwner, SourceOwnerIdentity, Symbol, TicketSource};

use crate::{
    AggregateKind, LogicalDeclarationId, LogicalDeclarationIdentity, LogicalDeclarationOwner,
};

/// An admitted source birth qualified by its actual instance or template owner.
///
/// The ordinal comes from the source issuer, not a HIR row or a syntax offset.
/// Generated introductions use their destination birth; imported views retain
/// their original birth and source owner.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct SourceNominalIdentity {
    owner: SourceOwnerIdentity,
    // The scope's source domain is already established by `owner`.
    file: jai_base::FileId,
    scope: crate::LogicalScopeId,
    declaration: LogicalDeclarationId,
}

impl std::fmt::Debug for SourceNominalIdentity {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SourceNominalIdentity")
            .field("owner", &self.owner)
            .field("source_scope", &self.source_scope())
            .field("declaration", &self.declaration)
            .finish()
    }
}

impl std::hash::Hash for SourceNominalIdentity {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.owner.hash(state);
        self.source_scope().hash(state);
        self.declaration.hash(state);
    }
}

/// Refusal to associate a source birth with unrelated source metadata.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceNominalIdentityError {
    DifferentSource,
    NotSourceBirth,
}

/// A source-owned leaf relative to its enclosing typed source/binding key.
///
/// `CurrentTemplate` never contains a future instance fingerprint or a private
/// owner token. The instance projection owner supplies the exact established
/// source key carried by `Instance`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum SourceReference<Instance, Leaf> {
    Instantiated { source: Instance, leaf: Leaf },
    CurrentTemplate { leaf: Leaf },
}

impl<Instance, Leaf> SourceReference<Instance, Leaf> {
    pub fn map_instantiated<Projection>(
        self,
        project: impl FnOnce(Instance) -> Projection,
    ) -> SourceReference<Projection, Leaf> {
        match self {
            Self::Instantiated { source, leaf } => SourceReference::Instantiated {
                source: project(source),
                leaf,
            },
            Self::CurrentTemplate { leaf } => SourceReference::CurrentTemplate { leaf },
        }
    }

    /// Attach a payload without changing its authenticated source relationship.
    pub fn map_leaf<Projection>(
        self,
        project: impl FnOnce(Leaf) -> Projection,
    ) -> SourceReference<Instance, Projection> {
        match self {
            Self::Instantiated { source, leaf } => SourceReference::Instantiated {
                source,
                leaf: project(leaf),
            },
            Self::CurrentTemplate { leaf } => SourceReference::CurrentTemplate {
                leaf: project(leaf),
            },
        }
    }
}

impl SourceNominalIdentity {
    pub fn from_source_birth(
        owner: jai_codetree::CodeSemanticOwner,
        source_scope: crate::LogicalScopeIdentity,
        birth: &LogicalDeclarationIdentity,
    ) -> Result<Self, SourceNominalIdentityError> {
        if birth.source_owner() != owner.source_domain()
            || birth.file() != owner.file
            || source_scope.source_owner() != owner.source_domain()
            || source_scope.file() != owner.file
        {
            return Err(SourceNominalIdentityError::DifferentSource);
        }
        let LogicalDeclarationOwner::Source(namespace) = birth.owner() else {
            return Err(SourceNominalIdentityError::NotSourceBirth);
        };
        if !matches!(
            (owner.source, namespace),
            (
                SourceOwnerIdentity::Instance(_),
                SourceOwnerIdentity::Instance(_)
            )
        ) && !matches!(
            (owner.source, namespace),
            (SourceOwnerIdentity::Template(actual), SourceOwnerIdentity::Template(expected))
                if actual == *expected
        ) {
            return Err(SourceNominalIdentityError::DifferentSource);
        }
        Ok(Self {
            owner: owner.source,
            file: source_scope.file(),
            scope: source_scope.issued_scope_id(),
            declaration: birth.declaration(),
        })
    }

    pub const fn owner(self) -> SourceOwnerIdentity {
        self.owner
    }

    pub const fn declaration(self) -> LogicalDeclarationId {
        self.declaration
    }

    pub const fn source_scope(self) -> crate::LogicalScopeIdentity {
        let source = match self.owner {
            SourceOwnerIdentity::Instance(owner) => SourceOwnerIdentity::Instance(owner.unit),
            SourceOwnerIdentity::Template(owner) => SourceOwnerIdentity::Template(owner),
        };
        crate::LogicalScopeIdentity::from_issued_scope(source, self.file, self.scope)
    }
}

/// A private nominal birth made by ownerless token-only source construction.
/// It cannot be interpreted as a canonical instance or emitted definition.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PrivateNominalIdentity(NonZeroU64);

impl PrivateNominalIdentity {
    pub(crate) fn fresh() -> Self {
        static NEXT: TicketSource = TicketSource::new();
        Self(
            NEXT.try_issue()
                .expect("private nominal identity space exhausted"),
        )
    }
}

/// Nominal authority, separate from names, spans and source fingerprints.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum NominalDefinitionIdentity {
    Source(SourceNominalIdentity),
    Private(PrivateNominalIdentity),
    /// An allocation issued only after the canonical instance owner selected
    /// its exact construction context. Digests are naming/indexing metadata.
    Instantiation {
        allocation: PrivateNominalIdentity,
        naming: crate::AggregateInstanceKey,
    },
    /// Sharing explicitly authorized by the compiler ABI catalogue.
    CompilerAbi {
        kind: AggregateKind,
        name: Symbol,
    },
}

impl NominalDefinitionIdentity {
    /// Canonical Code schema metadata, independent of member publication.
    pub fn code_node_kind(self) -> Option<jai_codetree::JaiCodeNodeKindTag> {
        self.code_node_traits().1
    }

    pub(crate) fn code_node_traits(self) -> (bool, Option<jai_codetree::JaiCodeNodeKindTag>) {
        let Self::CompilerAbi { name, .. } = self else {
            return (false, None);
        };
        let node = jai_codetree::code_tree_schema::NODE_TYPES
            .iter()
            .find(|node| node.name == name.as_str());
        (
            node.is_some_and(|node| node.base),
            node.and_then(|node| node.kind)
                .and_then(jai_codetree::JaiCodeNodeKindTag::from_schema_kind),
        )
    }

    /// Digest for operation-local indexing, never nominal admission authority.
    pub fn local_fingerprint(self) -> [u8; 32] {
        *blake3::hash(&self.local_identity_bytes()).as_bytes()
    }

    /// Issue a fresh private definition when no source-owned birth exists.
    pub fn fresh_private() -> Self {
        Self::Private(PrivateNominalIdentity::fresh())
    }

    pub(crate) fn instantiation(naming: crate::AggregateInstanceKey) -> Self {
        Self::Instantiation {
            allocation: PrivateNominalIdentity::fresh(),
            naming,
        }
    }

    /// Naming projection for an established instance or compiler catalogue.
    ///
    /// These bytes do not establish canonical owner equality. Portable module
    /// binding leaves are issued from the actual source/binding correspondence.
    pub fn naming_projection_bytes(self) -> Option<Vec<u8>> {
        let mut bytes = b"jai-nominal-definition-v1\0".to_vec();
        match self {
            Self::Source(SourceNominalIdentity {
                owner: SourceOwnerIdentity::Instance(InstanceSourceOwner { instance, .. }),
                declaration,
                ..
            }) => {
                bytes.push(0);
                bytes.extend_from_slice(&instance.0);
                bytes.extend_from_slice(&declaration.ordinal().to_le_bytes());
            },
            Self::CompilerAbi { kind, name } => {
                bytes.push(1);
                bytes.push(kind as u8);
                bytes.extend_from_slice(name.as_str().as_bytes());
            },
            Self::Instantiation { naming, .. } => {
                bytes.push(2);
                bytes.extend_from_slice(&naming.template.0);
                bytes.extend_from_slice(&naming.substitution.0);
            },
            Self::Source(_) | Self::Private(_) => return None,
        }
        Some(bytes)
    }

    /// Process-local indexing/fingerprinting bytes. Exact store lookup compares
    /// this typed identity itself, never these bytes or their digest.
    pub fn local_identity_bytes(self) -> Vec<u8> {
        let mut bytes = b"jai-private-nominal-definition-v1\0".to_vec();
        match self {
            Self::Source(SourceNominalIdentity {
                owner: SourceOwnerIdentity::Template(owner),
                declaration,
                ..
            }) => {
                bytes.push(0);
                bytes.extend_from_slice(&owner.local_identity_bytes());
                bytes.extend_from_slice(&declaration.ordinal().to_le_bytes());
            },
            Self::Private(identity) => {
                bytes.push(1);
                bytes.extend_from_slice(&identity.0.get().to_le_bytes());
            },
            Self::Instantiation { allocation, .. } => {
                bytes.push(3);
                bytes.extend_from_slice(&allocation.0.get().to_le_bytes());
            },
            Self::Source(SourceNominalIdentity {
                owner: SourceOwnerIdentity::Instance(owner),
                declaration,
                ..
            }) => {
                bytes.push(2);
                bytes.extend_from_slice(&owner.unit.0.to_le_bytes());
                bytes.extend_from_slice(&owner.instance.0);
                bytes.extend_from_slice(&declaration.ordinal().to_le_bytes());
            },
            Self::CompilerAbi { .. } => return self.naming_projection_bytes().unwrap(),
        }
        bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn template_definition(owner: jai_base::TemplateSourceOwner) -> SourceNominalIdentity {
        let source = SourceOwnerIdentity::<jai_base::UnitId>::Template(owner);
        let file = jai_base::FileId(81);
        let mut declarations =
            crate::DeclarationIdentityIssuer::new(SourceOwnerIdentity::Template(owner), file);
        let birth = declarations.issue().unwrap();
        let mut scopes = crate::ScopeIdentityIssuer::default();
        let scope = crate::LogicalScopeIdentity::from_issued_scope(source, file, scopes.issue());
        SourceNominalIdentity::from_source_birth(
            jai_codetree::CodeSemanticOwner {
                source: SourceOwnerIdentity::Template(owner),
                file,
                revision: jai_base::SourceRevision(1),
            },
            scope,
            &birth,
        )
        .unwrap()
    }

    #[test]
    fn equal_physical_template_sources_keep_distinct_nominal_store_entries() {
        let physical = jai_base::UnitFingerprint([0x81; 32]);
        let first = template_definition(jai_base::TemplateSourceOwnerIssuer.issue(physical));
        let second = template_definition(jai_base::TemplateSourceOwnerIssuer.issue(physical));
        let range = jai_base::TextRange::new(7, 23);
        let first_source = crate::AggregateSourceId::with_identity(
            81,
            range,
            NominalDefinitionIdentity::Source(first),
        );
        let second_source = crate::AggregateSourceId::with_identity(
            81,
            range,
            NominalDefinitionIdentity::Source(second),
        );
        let key = crate::AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Shared_Name".into(),
            source_fingerprint: 81,
        };
        let mut store = crate::AggregateStore::new();
        let a = store.allocate(key.clone());
        store.set_source(a, first_source).unwrap();
        assert_eq!(store.find_source(first_source), Some(a));
        assert_eq!(store.find_source(second_source), None);
        let b = store.allocate(key);
        store.set_source(b, second_source).unwrap();
        assert_ne!(a, b);
        assert_eq!(store.find_source(first_source), Some(a));
        assert_eq!(store.find_source(second_source), Some(b));
        let moved = crate::AggregateSourceId::with_identity(
            81,
            jai_base::TextRange::new(107, 123),
            first_source.identity,
        );
        assert_eq!(store.find_source(moved), Some(a));
        assert_eq!(first_source.identity.naming_projection_bytes(), None);
    }
}
