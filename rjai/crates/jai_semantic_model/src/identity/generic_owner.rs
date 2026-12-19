use std::hash::Hash;
use std::sync::Arc;

use crate::{
    CodeReferenceKey, ExecutableProviderDeclaration, ExecutableSourceIdentity, GeneratedOutputSlot,
    GenerationOperationIdentity, GenericPathStep, LogicalDeclarationIdentity, NormalizedValueKey,
    ProcedureSpecializationSlot, SemanticFingerprint, ValueKeyDomain,
};

/// A live binder owner's lookup digest, never a portable output identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GenericBinderOwnerKey(SemanticFingerprint);

impl GenericBinderOwnerKey {
    pub fn from_local_fingerprint(fingerprint: SemanticFingerprint) -> Self {
        Self(fingerprint)
    }

    pub fn local_fingerprint(self) -> SemanticFingerprint {
        self.0
    }
}

/// Provider-owned binder namespace for an authored header. Live adoption
/// inputs are layered on top of this source declaration by `GenericBinderAdoption`.
pub fn provider_generic_binder_owner_key(
    provider: ExecutableProviderDeclaration,
) -> GenericBinderOwnerKey {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"jai-provider-generic-binder-owner-v1\0");
    match provider.source.owner {
        jai_base::SourceOwnerIdentity::Instance(owner) => {
            hasher.update(&owner.unit.0.to_le_bytes());
            hasher.update(&owner.instance.as_bytes());
        },
        jai_base::SourceOwnerIdentity::Template(owner) => {
            hasher.update(b"template\0");
            hasher.update(&owner.local_identity_bytes());
        },
    }
    hasher.update(&provider.source.revision.0.to_le_bytes());
    hasher.update(&provider.declaration_slot.to_le_bytes());
    hasher.update(&provider.declaration_fingerprint);
    GenericBinderOwnerKey(SemanticFingerprint(*hasher.finalize().as_bytes()))
}

/// Original source presentation and its independently issued operation identity.
/// The source revision is payload; equality follows the operation.
#[derive(Clone, Debug)]
pub struct GenericBinderOccurrence {
    pub source: ExecutableSourceIdentity,
    pub operation: GenerationOperationIdentity,
}

impl PartialEq for GenericBinderOccurrence {
    fn eq(&self, other: &Self) -> bool {
        self.operation == other.operation
    }
}

impl Eq for GenericBinderOccurrence {}

impl PartialOrd for GenericBinderOccurrence {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for GenericBinderOccurrence {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.operation.cmp(&other.operation)
    }
}

impl Hash for GenericBinderOccurrence {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.operation.hash(state);
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GenericBinderInput {
    pub declaration: LogicalDeclarationIdentity,
    pub slot: Option<ProcedureSpecializationSlot>,
    pub value: Arc<NormalizedValueKey>,
}

/// Exact generative ownership, independent of header/body product revisions.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GeneratedDeclarationOwner {
    pub producer: super::GenerationOperationOwner,
    pub operation: GenerationOperationIdentity,
    pub signature_route: Vec<GenericPathStep>,
    pub code: Option<CodeReferenceKey>,
    pub enclosing: Option<Arc<Self>>,
    pub output_path: Vec<GeneratedOutputSlot>,
    pub inputs: Vec<GenericBinderInput>,
}

/// Original header custody and the immutable key of its generated owner.
///
/// Fresh generated declarations have independent binders per source
/// generation occurrence and enclosing inputs; imported views retain that owner.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GenericBinderAdoption {
    pub domain: ValueKeyDomain,
    pub header: Option<ExecutableProviderDeclaration>,
    pub owner: Arc<GeneratedDeclarationOwner>,
}

impl GenericBinderAdoption {
    pub fn owner_key(&self) -> GenericBinderOwnerKey {
        GenericBinderOwnerKey(crate::fingerprint::local_fingerprint(
            b"jai-live-generic-binder-adoption-v1\0",
            &(self.domain, &self.owner),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        AllocationIdentity, AllocationReferenceKey, OutputProjectionBuilder, OutputReference,
        ReferenceValueKey, SemanticUniverseId, StorageKeyReference, StorageKeyRun, StorageValueKey,
        Target, TargetSpec, TypeId,
    };

    fn adoption() -> GenericBinderAdoption {
        let source = ExecutableSourceIdentity {
            owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                unit: jai_base::UnitId(17),
                instance: jai_base::UnitInstanceFingerprint([29; 32]),
            }),
            revision: jai_base::SourceRevision(3),
        };
        let mut issuer = crate::DeclarationIdentityIssuer::new(
            jai_base::SourceOwnerIdentity::Instance((
                source.owner.instance().unwrap().unit,
                crate::FileNamespaceId::Instance(source.owner.instance().unwrap().instance),
            )),
            jai_base::FileId(19),
        );
        let producer = crate::GenerationOperationOwner::Declaration(
            issuer.issue().expect("source declaration identity"),
        );
        let operation = issuer
            .issue_generation_operation(producer.clone())
            .expect("source generation operation");
        GenericBinderAdoption {
            domain: ValueKeyDomain {
                universe: SemanticUniverseId::fresh(),
                target: TargetSpec::of(Target::LinuxX64),
            },
            header: Some(ExecutableProviderDeclaration {
                source,
                declaration_slot: 7,
                declaration_fingerprint: [11; 32],
            }),
            owner: Arc::new(GeneratedDeclarationOwner {
                producer: producer.clone(),
                operation,
                signature_route: vec![GenericPathStep::Return(1)],
                code: None,
                enclosing: None,
                output_path: vec![GeneratedOutputSlot::Source(
                    issuer.issue().expect("source declaration"),
                )],
                inputs: Vec::new(),
            }),
        }
    }

    fn pointer_input(
        adoption: &GenericBinderAdoption,
        allocation: AllocationIdentity,
    ) -> GenericBinderInput {
        GenericBinderInput {
            declaration: adoption.owner.producer.declaration().unwrap().clone(),
            slot: Some(ProcedureSpecializationSlot::Baked(2)),
            value: Arc::new(NormalizedValueKey {
                domain: adoption.domain,
                ty: TypeId(7),
                storage: StorageValueKey::new(
                    [StorageKeyRun::Reference {
                        group: 0,
                        source: 0,
                        length: 8,
                        initialized: true,
                    }],
                    &[StorageKeyReference {
                        interpretation: ReferenceValueKey::Storage(AllocationReferenceKey {
                            view_origin: None,
                            allocation,
                            displacement: 11,
                        }),
                        width: 8,
                    }],
                )
                .unwrap(),
            }),
        }
    }

    #[test]
    fn generated_source_output_distinguishes_equal_ordinals_from_different_sources() {
        let mut first = crate::DeclarationIdentityIssuer::new(
            jai_base::SourceOwnerIdentity::Instance((
                jai_base::UnitId(31),
                crate::FileNamespaceId::Standalone {
                    unit: jai_base::UnitId(31),
                    file: jai_base::FileId(31),
                },
            )),
            jai_base::FileId(31),
        );
        let mut second = crate::DeclarationIdentityIssuer::new(
            jai_base::SourceOwnerIdentity::Instance((
                jai_base::UnitId(32),
                crate::FileNamespaceId::Standalone {
                    unit: jai_base::UnitId(32),
                    file: jai_base::FileId(32),
                },
            )),
            jai_base::FileId(32),
        );
        let first = first.issue().unwrap();
        let second = second.issue().unwrap();
        assert_eq!(
            first.declaration().ordinal(),
            second.declaration().ordinal()
        );
        assert_ne!(
            GeneratedOutputSlot::Source(first),
            GeneratedOutputSlot::Source(second),
            "a provider declaration is not its caller's equal local ordinal"
        );
    }

    #[test]
    fn live_adoptions_keep_actual_allocations_outside_output_namespaces() {
        let mut first = adoption();
        let value = pointer_input(&first, AllocationIdentity::fresh().unwrap());
        Arc::make_mut(&mut first.owner).inputs.push(value);
        let mut second = first.clone();
        let value = pointer_input(&second, AllocationIdentity::fresh().unwrap());
        Arc::make_mut(&mut second.owner).inputs[0] = value;
        assert_ne!(first, second);
        assert_ne!(first.owner_key(), second.owner_key());

        let output = |owner: &GenericBinderAdoption| {
            let mut builder =
                OutputProjectionBuilder::new(&crate::FrozenTarget::of(Target::LinuxX64));
            builder
                .append_value(
                    SemanticFingerprint([23; 32]),
                    &owner.owner.inputs[0].value,
                    |_, _| Ok::<_, ()>(b"pointer".to_vec()),
                    |_, reference| match reference {
                        ReferenceValueKey::Storage(reference) => {
                            Ok(OutputReference::Allocation(*reference))
                        },
                        _ => Err(()),
                    },
                )
                .unwrap();
            builder.finish()
        };
        let first_output = output(&first);
        let second_output = output(&second);
        assert_eq!(first_output.digest(), second_output.digest());
        let original = first.owner_key();
        let _unrelated = output(&second);
        assert_eq!(first.owner_key(), original);
    }

    #[test]
    fn adoption_source_routes_and_slot_tags_are_independent() {
        let original = adoption();
        let changed_operation = {
            let mut issuer = crate::DeclarationIdentityIssuer::new(
                match original.owner.producer.declaration().unwrap().owner() {
                    crate::LogicalDeclarationOwner::Source(owner) => {
                        owner.map_instance(|namespace| {
                            (original.owner.producer.unit().unwrap(), namespace)
                        })
                    },
                    crate::LogicalDeclarationOwner::Generated(_) => unreachable!(),
                },
                original.owner.producer.file(),
            );
            issuer
                .issue_generation_operation(original.owner.producer.clone())
                .expect("source generation operation")
        };
        for changed in [
            {
                let mut owner = original.clone();
                Arc::make_mut(&mut owner.owner).operation = changed_operation.clone();
                owner
            },
            {
                let mut owner = original.clone();
                Arc::make_mut(&mut owner.owner)
                    .output_path
                    .push(GeneratedOutputSlot::Source(
                        original.owner.producer.declaration().unwrap().clone(),
                    ));
                owner
            },
            {
                let mut owner = original.clone();
                Arc::make_mut(&mut owner.owner)
                    .signature_route
                    .push(GenericPathStep::Index(2));
                owner
            },
            {
                let mut owner = original.clone();
                Arc::make_mut(&mut owner.owner).enclosing = Some(Arc::clone(&original.owner));
                owner
            },
            {
                let mut owner = original.clone();
                owner.domain.universe = SemanticUniverseId::fresh();
                owner
            },
        ] {
            assert_ne!(original, changed);
            assert_ne!(original.owner_key(), changed.owner_key());
        }

        let mut generic = original.clone();
        let value = pointer_input(&generic, AllocationIdentity::fresh().unwrap());
        Arc::make_mut(&mut generic.owner).inputs.push(value);
        let mut baked = generic.clone();
        Arc::make_mut(&mut generic.owner).inputs[0].slot =
            Some(ProcedureSpecializationSlot::Generic(2));
        Arc::make_mut(&mut baked.owner).inputs[0].slot =
            Some(ProcedureSpecializationSlot::Baked(2));
        assert_ne!(generic.owner_key(), baked.owner_key());
    }

    #[test]
    fn retained_adoption_views_and_reverse_work_order_keep_the_owner() {
        let first = Arc::new(adoption());
        let mut other = first.as_ref().clone();
        let mut issuer = crate::DeclarationIdentityIssuer::new(
            match first.owner.producer.declaration().unwrap().owner() {
                crate::LogicalDeclarationOwner::Source(owner) => owner
                    .map_instance(|namespace| (first.owner.producer.unit().unwrap(), namespace)),
                crate::LogicalDeclarationOwner::Generated(_) => unreachable!(),
            },
            first.owner.producer.file(),
        );
        let other_operation = issuer
            .issue_generation_operation(first.owner.producer.clone())
            .expect("source generation operation");
        Arc::make_mut(&mut other.owner).operation = other_operation;
        let second = Arc::new(other);
        let forward = [Arc::clone(&first), Arc::clone(&second)]
            .map(|owner| (owner.owner.operation.clone(), owner.owner_key()));
        let reverse = [Arc::clone(&second), Arc::clone(&first)]
            .map(|owner| (owner.owner.operation.clone(), owner.owner_key()));
        assert_eq!(forward[0], reverse[1]);
        assert_eq!(forward[1], reverse[0]);
        assert_eq!(first.as_ref(), Arc::clone(&first).as_ref());
        assert_eq!(first.owner_key(), Arc::clone(&first).owner_key());
    }
}
