use std::num::NonZeroU64;

use jai_base::{SourceOwnerIdentity, SourceRevision, TicketSource};

use crate::{ProcedureSpecialization, SemanticFingerprint, Substitution, TypeId};

mod declaration;
mod generated_graph;
#[path = "identity/generic_owner.rs"]
mod generic_owner;
#[path = "identity/source_use.rs"]
mod source_use;

pub use declaration::{
    DeclarationIdentityError, DeclarationIdentityIssuer, DeclarationProductKey, FileNamespaceId,
    GeneratedDeclarationIssuer, GeneratedOutputSlot, GenerationOperationId,
    GenerationOperationIdentity, GenerationOperationOwner, LogicalDeclarationId,
    LogicalDeclarationIdentity, LogicalDeclarationOwner, LogicalSourceIdentity,
    SemanticDeclarationIdentity,
};
pub use generated_graph::{
    GeneratedGraphOccurrence, GeneratedGraphOccurrenceError, GraphOperationOrigin,
    GraphOperationRole, GraphOperationSelection, GraphOperationSource, StatementOperationRole,
};
pub use generic_owner::{
    GeneratedDeclarationOwner, GenericBinderAdoption, GenericBinderInput, GenericBinderOccurrence,
    GenericBinderOwnerKey, provider_generic_binder_owner_key,
};
pub use source_use::{
    HygieneSourceImage, LogicalScopeId, LogicalScopeIdentity, LogicalSyntaxContextId,
    LookupPosition, ScopeIdentityIssuer, SourceOrdinal, SourceOrdinalIssuer, SourceUse,
    SourceUseCursor, SourceUseOrder, SourceUseRelationship, SyntaxContextIdentityIssuer,
};

static NEXT_SEMANTIC_UNIVERSE_ID: TicketSource = TicketSource::new();

/// The source unit whose declarations provide one executable semantic fact.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ExecutableSourceIdentity {
    /// Source ownership retained by the checked operation, including pre-instance
    /// template operations. Canonical instance bindings remain separate inputs.
    pub owner: SourceOwnerIdentity,
    pub revision: SourceRevision,
}

impl From<jai_codetree::CodeSemanticOwner> for ExecutableSourceIdentity {
    fn from(source: jai_codetree::CodeSemanticOwner) -> Self {
        Self {
            owner: source.source,
            revision: source.revision,
        }
    }
}

impl ExecutableSourceIdentity {
    /// Preserve private template ownership while projecting instance coordinates.
    pub fn source_domain(self) -> SourceOwnerIdentity<jai_base::UnitId> {
        self.owner.map_instance(|owner| owner.unit)
    }

    /// Source provenance owner, without inventing a canonical template instance.
    pub fn source_origin_owner(self) -> SourceOwnerIdentity<jai_base::UnitInstanceFingerprint> {
        self.owner.map_instance(|owner| owner.instance)
    }
}

/// The exact source declaration that owns an executable body or callable.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ExecutableProviderDeclaration {
    pub source: ExecutableSourceIdentity,
    pub declaration_slot: u32,
    pub declaration_fingerprint: [u8; 32],
}

impl ExecutableProviderDeclaration {
    /// Project the original owner-qualified lexical declaration, excluding
    /// process-local lookup slots and source publication revisions.
    pub fn persistent_identity_bytes(self) -> Option<Vec<u8>> {
        let owner = self.source.owner.instance()?;
        let mut bytes = b"jai-provider-declaration-v1\0".to_vec();
        bytes.extend_from_slice(&owner.instance.0);
        bytes.extend_from_slice(&self.declaration_fingerprint);
        Some(bytes)
    }

    /// Internal identity for source products, including a private template header.
    ///
    /// Template bytes remain process-local and cannot supply linkage/output
    /// identity. Portable consumers use `persistent_identity_bytes`.
    pub fn local_identity_bytes(self) -> Vec<u8> {
        match self.source.owner {
            SourceOwnerIdentity::Instance(owner) => {
                let mut bytes = b"jai-provider-declaration-v1\0".to_vec();
                bytes.extend_from_slice(&owner.instance.0);
                bytes.extend_from_slice(&self.declaration_fingerprint);
                bytes
            },
            SourceOwnerIdentity::Template(owner) => {
                let mut bytes = b"jai-template-declaration-v1\0".to_vec();
                bytes.extend_from_slice(&owner.local_identity_bytes());
                bytes.extend_from_slice(&self.declaration_slot.to_le_bytes());
                bytes.extend_from_slice(&self.declaration_fingerprint);
                bytes
            },
        }
    }
}

/// A reflected built-in Context has no source file or unit.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum InitializerSource {
    Authored(ExecutableSourceIdentity),
    BuiltinContext,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ExecutableCallableOrigin {
    Declaration {
        provider: ExecutableProviderDeclaration,
        /// Issued source-owner definition number, independent of the provider row.
        body_slot: u32,
        body_fingerprint: [u8; 32],
    },
    GeneratedLambda {
        source: ExecutableSourceIdentity,
        expression_slot: u32,
        expression_fingerprint: [u8; 32],
    },
    GeneratedInitializer {
        source: InitializerSource,
        target: TypeId,
        target_fingerprint: SemanticFingerprint,
        initializer_fingerprint: SemanticFingerprint,
    },
    /// Callable body selected from an admitted generated Code graph occurrence.
    Graph {
        source: ExecutableSourceIdentity,
        operation: std::sync::Arc<GraphOperationOrigin>,
    },
    CallerSensitive {
        source_identity: crate::SemanticFingerprint,
        caller_fingerprint: [u8; 32],
        instruction: u32,
        base_fingerprint: [u8; 32],
    },
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ExecutableCallableSpecialization {
    pub substitution: Substitution,
    pub specialization: Vec<ProcedureSpecialization>,
    /// Actual canonical source/binding selection for independent body execution.
    /// This local identity must be projected through its owning source key for output.
    pub body_bindings: Option<ExecutableBodyBindingsId>,
    /// Exact body-production selection, independent of its canonical environment.
    pub body_version: Option<ExecutableBodyVersionId>,
}

/// Process-local identity issued for an exact canonical body source/environment.
///
/// Equality names the original owner-issued allocation, not a signature or hash.
/// Its issuer retains the actual source/bindings; this token is not an admission
/// capability or a portable source name.
#[derive(Clone)]
pub struct ExecutableBodyBindingsId(std::sync::Arc<()>);

impl ExecutableBodyBindingsId {
    /// Issue once when the canonical body owner admits a new exact selection.
    pub fn fresh() -> Self {
        Self(std::sync::Arc::new(()))
    }
}

impl std::fmt::Debug for ExecutableBodyBindingsId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ExecutableBodyBindingsId(<opaque>)")
    }
}

impl PartialEq for ExecutableBodyBindingsId {
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for ExecutableBodyBindingsId {}
impl PartialOrd for ExecutableBodyBindingsId {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for ExecutableBodyBindingsId {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        std::sync::Arc::as_ptr(&self.0).cmp(&std::sync::Arc::as_ptr(&other.0))
    }
}
impl std::hash::Hash for ExecutableBodyBindingsId {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::hash::Hash::hash(&std::sync::Arc::as_ptr(&self.0), state);
    }
}

/// Process-local identity issued once for a body demand's executable version.
///
/// The body family retains the original frontier, inputs and publication state.
/// Issuance alone is not completed checking or a closed executable certificate.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ExecutableBodyVersionId(ExecutableBodyBindingsId);

impl ExecutableBodyVersionId {
    /// Allocate at the existing body family's new-demand boundary.
    pub fn fresh() -> Self {
        Self(ExecutableBodyBindingsId::fresh())
    }
}

/// Source identity retained by callable constants independently of linkage text.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ExecutableCallableIdentity {
    pub origin: ExecutableCallableOrigin,
    pub specialization: Option<ExecutableCallableSpecialization>,
}

impl ExecutableCallableOrigin {
    /// The one portable projection of a callable's original source owner.
    pub fn persistent_identity_bytes(&self) -> Option<Vec<u8>> {
        fn bytes(output: &mut Vec<u8>, value: &[u8]) {
            output.extend_from_slice(&(value.len() as u64).to_le_bytes());
            output.extend_from_slice(value);
        }
        fn source(output: &mut Vec<u8>, source: ExecutableSourceIdentity) -> Option<()> {
            output.extend_from_slice(&source.owner.instance()?.instance.0);
            Some(())
        }

        let mut output = Vec::new();
        match self {
            ExecutableCallableOrigin::Declaration {
                provider,
                body_slot,
                ..
            } => {
                output.push(0);
                source(&mut output, provider.source)?;
                output.extend_from_slice(&body_slot.to_le_bytes());
            },
            ExecutableCallableOrigin::GeneratedLambda {
                source: owner,
                expression_fingerprint,
                ..
            } => {
                output.push(1);
                source(&mut output, *owner)?;
                bytes(&mut output, expression_fingerprint);
            },
            ExecutableCallableOrigin::GeneratedInitializer {
                source: owner,
                target_fingerprint,
                ..
            } => {
                match owner {
                    InitializerSource::Authored(owner) => {
                        output.push(2);
                        source(&mut output, *owner)?;
                    },
                    InitializerSource::BuiltinContext => output.push(4),
                }
                bytes(&mut output, &target_fingerprint.0);
            },
            ExecutableCallableOrigin::CallerSensitive {
                source_identity, ..
            } => {
                output.push(3);
                bytes(&mut output, &source_identity.0);
            },
            ExecutableCallableOrigin::Graph { .. } => return None,
        }
        Some(output)
    }
}

impl crate::ResolvedLibraryRequest {
    /// Append a length-framed library choice, distinguishing linker names, sonames and paths.
    pub fn append_identity_bytes(&self, output: &mut Vec<u8>) {
        fn bytes(output: &mut Vec<u8>, value: &[u8]) {
            output.extend_from_slice(&(value.len() as u64).to_le_bytes());
            output.extend_from_slice(value);
        }
        match self {
            crate::ResolvedLibraryRequest::Bundled(provider) => {
                output.push(0);
                bytes(output, provider.module_name().as_bytes());
            },
            crate::ResolvedLibraryRequest::External(library) => match library {
                crate::LinkerLibraryIdentity::LogicalName(name) => {
                    output.push(1);
                    bytes(output, name.as_bytes());
                },
                crate::LinkerLibraryIdentity::SystemFilename(name) => {
                    output.push(2);
                    bytes(output, name.as_bytes());
                },
                crate::LinkerLibraryIdentity::Path(path) => {
                    output.push(3);
                    bytes(output, path.as_os_str().as_encoded_bytes());
                },
                crate::LinkerLibraryIdentity::PreferArchive(path) => {
                    output.push(4);
                    bytes(output, path.as_os_str().as_encoded_bytes());
                },
                crate::LinkerLibraryIdentity::ImportLibrary(path) => {
                    output.push(5);
                    bytes(output, path.as_os_str().as_encoded_bytes());
                },
            },
        }
    }
}

impl crate::ForeignProcedureKey {
    pub fn persistent_identity_bytes(
        &self,
        mut type_identity: impl FnMut(TypeId) -> Option<Vec<u8>>,
    ) -> Option<Vec<u8>> {
        fn bytes(output: &mut Vec<u8>, value: &[u8]) {
            output.extend_from_slice(&(value.len() as u64).to_le_bytes());
            output.extend_from_slice(value);
        }

        let mut output = b"jai-output-foreign-procedure-v1\0".to_vec();
        bytes(
            &mut output,
            &self.declaration.source.owner.instance()?.instance.0,
        );
        output.extend_from_slice(&self.definition.ordinal().to_le_bytes());
        bytes(
            &mut output,
            &self.library_declaration.persistent_identity_bytes()?,
        );
        self.library.append_identity_bytes(&mut output);
        bytes(&mut output, self.symbol.as_bytes());
        output.push(match self.signature.calling_convention {
            crate::ExecutableCallingConvention::Jai => 0,
            crate::ExecutableCallingConvention::C => 1,
            crate::ExecutableCallingConvention::CxxNonPod => 2,
        });
        output.extend_from_slice(&[
            self.signature.has_context() as u8,
            self.signature.variadic as u8,
            self.signature.compile_time_only as u8,
        ]);
        match self.signature.context_type {
            Some(ty) => {
                output.push(1);
                bytes(&mut output, &type_identity(ty)?);
            },
            None => output.push(0),
        }
        for types in [&self.signature.parameters, &self.signature.returns] {
            output.extend_from_slice(&(types.len() as u64).to_le_bytes());
            for ty in types {
                bytes(&mut output, &type_identity(*ty)?);
            }
        }
        Some(output)
    }
}

impl ExecutableCallableIdentity {
    /// Caller-sensitive and independently bound bodies require their retained
    /// caller/source/binding projection; a source occurrence or local token alone
    /// is not a portable identity.
    pub fn stable_fingerprint_bytes(
        &self,
        mut type_identity: impl FnMut(TypeId) -> Option<Vec<u8>>,
        mut value_identity: impl FnMut(&crate::NormalizedValueKey) -> Option<Vec<u8>>,
    ) -> Option<Vec<u8>> {
        fn bytes(output: &mut Vec<u8>, value: &[u8]) {
            output.extend_from_slice(&(value.len() as u64).to_le_bytes());
            output.extend_from_slice(value);
        }
        if matches!(
            &self.origin,
            ExecutableCallableOrigin::CallerSensitive { .. }
        ) {
            return None;
        }
        let mut output = self.origin.persistent_identity_bytes()?;
        if let Some(specialization) = &self.specialization {
            // The owning source projection supplies the complete actual binding
            // key. An opaque local body identity cannot become linkage bytes.
            if specialization.body_bindings.is_some() || specialization.body_version.is_some() {
                return None;
            }
            output.push(1);
            let substitution = specialization.substitution.iter().collect::<Vec<_>>();
            output.extend_from_slice(&(substitution.len() as u64).to_le_bytes());
            for entry in substitution {
                match entry.key {
                    crate::SubstitutionKey::Generic(identity) => {
                        output.push(0);
                        bytes(&mut output, &identity.0);
                    },
                    crate::SubstitutionKey::Baked { owner, ordinal } => {
                        output.push(1);
                        bytes(&mut output, &owner.0);
                        output.extend_from_slice(&ordinal.to_le_bytes());
                    },
                }
                match &entry.value {
                    crate::SubstitutionValue::Type(ty) => {
                        output.push(0);
                        bytes(&mut output, &type_identity(*ty)?);
                    },
                    crate::SubstitutionValue::Value(value) => {
                        output.push(1);
                        bytes(&mut output, &value_identity(value.identity())?);
                    },
                }
            }
            output.extend_from_slice(&(specialization.specialization.len() as u64).to_le_bytes());
            for part in &specialization.specialization {
                match part.slot {
                    crate::ProcedureSpecializationSlot::Generic(slot) => {
                        output.push(0);
                        output.extend_from_slice(&slot.to_le_bytes());
                    },
                    crate::ProcedureSpecializationSlot::Baked(slot) => {
                        output.push(1);
                        output.extend_from_slice(&slot.to_le_bytes());
                    },
                }
                match &part.value {
                    crate::ProcedureSpecializationValue::Type(ty) => {
                        output.push(0);
                        bytes(&mut output, &type_identity(*ty)?);
                    },
                    crate::ProcedureSpecializationValue::Value(value) => {
                        output.push(1);
                        bytes(&mut output, &value_identity(value)?);
                    },
                }
            }
        } else {
            output.push(0);
        }
        Some(output)
    }
}

/// Opaque identity for one process-local semantic universe.
///
/// Snapshots of one universe retain this identity; independently created
/// universes receive a new one.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SemanticUniverseId(NonZeroU64);

impl std::fmt::Debug for SemanticUniverseId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("SemanticUniverseId(<opaque>)")
    }
}

impl SemanticUniverseId {
    /// Allocate the next identity without allowing the counter to wrap.
    pub fn fresh() -> Self {
        Self(
            NEXT_SEMANTIC_UNIVERSE_ID
                .try_issue()
                .expect("semantic universe id space exhausted"),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fresh_ids_are_nonzero_and_unique() {
        let first = SemanticUniverseId::fresh();
        let second = SemanticUniverseId::fresh();

        assert_ne!(first, second);
        assert_ne!(first.0.get(), 0);
        assert_ne!(second.0.get(), 0);
        assert_eq!(format!("{first:?}"), "SemanticUniverseId(<opaque>)");
        assert_eq!(format!("{second:?}"), "SemanticUniverseId(<opaque>)");
    }

    #[test]
    fn persistent_callable_projection_excludes_local_owner_slots_and_revisions() {
        let source = ExecutableSourceIdentity {
            owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                unit: jai_base::UnitId(37),
                instance: jai_base::UnitInstanceFingerprint([0x51; 32]),
            }),
            revision: SourceRevision(79),
        };
        let callable = |source, declaration_slot, body_slot| ExecutableCallableIdentity {
            origin: ExecutableCallableOrigin::Declaration {
                provider: ExecutableProviderDeclaration {
                    source,
                    declaration_slot,
                    declaration_fingerprint: [0xAB; 32],
                },
                body_slot,
                body_fingerprint: [0xCD; 32],
            },
            specialization: None,
        };
        let first = callable(source, 11, 13);
        let second = callable(
            ExecutableSourceIdentity {
                owner: source
                    .owner
                    .map_instance(|owner| jai_base::InstanceSourceOwner {
                        unit: jai_base::UnitId(701),
                        ..owner
                    }),
                revision: SourceRevision(903),
            },
            17,
            13,
        );
        assert_ne!(first, second);
        assert_ne!(format!("{first:?}"), format!("{second:?}"));
        assert_eq!(
            first.stable_fingerprint_bytes(|_| None, |_| None).unwrap(),
            second.stable_fingerprint_bytes(|_| None, |_| None).unwrap(),
        );
        let different_definition = callable(source, 11, 19);
        assert_ne!(
            first.stable_fingerprint_bytes(|_| None, |_| None).unwrap(),
            different_definition
                .stable_fingerprint_bytes(|_| None, |_| None)
                .unwrap(),
        );
        let different_owner = callable(
            ExecutableSourceIdentity {
                owner: source
                    .owner
                    .map_instance(|owner| jai_base::InstanceSourceOwner {
                        instance: jai_base::UnitInstanceFingerprint([0xEF; 32]),
                        ..owner
                    }),
                ..source
            },
            11,
            13,
        );
        assert_ne!(
            first.stable_fingerprint_bytes(|_| None, |_| None).unwrap(),
            different_owner
                .stable_fingerprint_bytes(|_| None, |_| None)
                .unwrap(),
        );
    }

    #[test]
    fn caller_sensitive_source_origin_excludes_local_activation_hashes() {
        let callable = |source_identity, local| ExecutableCallableIdentity {
            origin: ExecutableCallableOrigin::CallerSensitive {
                source_identity: crate::SemanticFingerprint([source_identity; 32]),
                caller_fingerprint: [local; 32],
                instruction: u32::from(local),
                base_fingerprint: [local.wrapping_add(1); 32],
            },
            specialization: None,
        };
        let first = callable(37, 11);
        let second = callable(37, 79);
        assert_ne!(first, second);
        assert_ne!(format!("{first:?}"), format!("{second:?}"));
        assert_eq!(
            first.origin.persistent_identity_bytes(),
            second.origin.persistent_identity_bytes(),
        );
        assert_ne!(
            first.origin.persistent_identity_bytes(),
            callable(53, 11).origin.persistent_identity_bytes(),
        );
    }

    #[test]
    fn caller_sensitive_fingerprint_requires_retained_caller_and_base_inputs() {
        let callable = ExecutableCallableIdentity {
            origin: ExecutableCallableOrigin::CallerSensitive {
                source_identity: crate::SemanticFingerprint([37; 32]),
                caller_fingerprint: [11; 32],
                instruction: 53,
                base_fingerprint: [79; 32],
            },
            specialization: None,
        };
        assert!(
            callable
                .stable_fingerprint_bytes(
                    |_| panic!("a source occurrence cannot supply caller/base type bindings"),
                    |_| panic!("a source occurrence cannot supply caller/base value bindings"),
                )
                .is_none()
        );
    }
}
