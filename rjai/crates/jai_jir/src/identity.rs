use std::hash::{Hash, Hasher};
use std::sync::Arc;

use jai_semantic_model::{
    ExecutableProviderDeclaration, ExecutableSourceIdentity, ProcedureSpecialization,
    SemanticFingerprint, SemanticUniverseId, Substitution, TypeId,
};

use super::InstId;

mod output;
pub use output::{
    ExecutableOutputAppend, OutputBodySelection, OutputBodySelectionError, OutputPreparationError,
    PreparedExecutableOutput,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SyntheticExpressionPurpose {
    CompileTimeCall,
    DeclarationDefault,
    /// A default evaluated for one selected caller activation.
    CallerDefault {
        caller: ExecutableSourceIdentity,
        caller_occurrence: [u8; 32],
        activation: SemanticFingerprint,
    },
    GatheredPack {
        candidate: ExecutableProviderDeclaration,
        formal: u32,
    },
    Print,
    Format,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SyntheticExpressionSlot {
    Expression(u32),
    Statement(u32),
    DeclarationDefault(u32),
}

/// Execution role of a body emitted from a selected Code graph operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GraphBodyPurpose {
    /// A procedure value or other directly callable graph body.
    Callable,
    /// A compiler-generated expression or statement evaluation.
    Synthetic(SyntheticExpressionPurpose),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ExecutableBodyOrigin {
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
        source: jai_semantic_model::InitializerSource,
        target: TypeId,
        target_fingerprint: SemanticFingerprint,
        initializer_fingerprint: SemanticFingerprint,
    },
    /// An internal read of one frozen workspace type-table frontier.
    WorkspaceTypeTable,
    GeneratedEntryWrapper {
        source: ExecutableSourceIdentity,
        /// Issued definition number of the declaration wrapped by this entry.
        declaration_slot: u32,
        declaration_fingerprint: [u8; 32],
    },
    Synthetic {
        source: ExecutableSourceIdentity,
        purpose: SyntheticExpressionPurpose,
        occurrence_slot: SyntheticExpressionSlot,
        occurrence_fingerprint: [u8; 32],
    },
    /// A body selected from an admitted generated Code graph occurrence.
    Graph {
        source: ExecutableSourceIdentity,
        operation: jai_semantic_model::GraphOperationOrigin,
        purpose: GraphBodyPurpose,
    },
    CallerSensitive {
        source_identity: SemanticFingerprint,
        caller_fingerprint: [u8; 32],
        instruction: InstId,
        base_fingerprint: [u8; 32],
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ExecutableStage {
    Runtime,
    CompileTime,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ExecutableSpecialization {
    pub substitution: Substitution,
    pub specialization: Vec<ProcedureSpecialization>,
    /// Exact independently selected body environment, owned by its canonical input.
    pub body_bindings: Option<jai_semantic_model::ExecutableBodyBindingsId>,
    /// Version issued by the actual body family; admission bindings are not a version.
    pub body_version: Option<jai_semantic_model::ExecutableBodyVersionId>,
}

/// The exact identity of one executable body. Keys are cloned into every
/// graph edge, map, and diagnostic that names a body, so the identity is
/// shared behind an `Arc`; equality, order, and hashing are by content.
#[derive(Clone)]
pub struct ExecutableBodyKey(Arc<SharedBodyIdentity>);

struct SharedBodyIdentity {
    identity: ExecutableBodyIdentity,
    // Graph ingress resolves clones of the same (often specialized) identity
    // repeatedly. Hash the semantic content once; equality still resolves collisions.
    hash: u64,
}

impl Hash for ExecutableBodyKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.0.hash);
    }
}
impl PartialEq for ExecutableBodyKey {
    fn eq(&self, rhs: &Self) -> bool {
        Arc::ptr_eq(&self.0, &rhs.0)
            || (self.0.hash == rhs.0.hash && self.identity() == rhs.identity())
    }
}
impl Eq for ExecutableBodyKey {}
impl Ord for ExecutableBodyKey {
    fn cmp(&self, rhs: &Self) -> std::cmp::Ordering {
        if Arc::ptr_eq(&self.0, &rhs.0) {
            std::cmp::Ordering::Equal
        } else {
            self.identity().cmp(rhs.identity())
        }
    }
}
impl PartialOrd for ExecutableBodyKey {
    fn partial_cmp(&self, rhs: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(rhs))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ExecutableBodyIdentity {
    pub universe: SemanticUniverseId,
    pub origin: ExecutableBodyOrigin,
    pub stage: ExecutableStage,
    pub specialization: Option<ExecutableSpecialization>,
}

impl From<ExecutableBodyIdentity> for ExecutableBodyKey {
    fn from(identity: ExecutableBodyIdentity) -> Self {
        let mut hasher = rustc_hash::FxHasher::default();
        identity.hash(&mut hasher);
        Self(Arc::new(SharedBodyIdentity {
            identity,
            hash: hasher.finish(),
        }))
    }
}

impl ExecutableBodyKey {
    /// The full owner-qualified identity, including its semantic universe and stage.
    pub fn identity(&self) -> &ExecutableBodyIdentity {
        &self.0.identity
    }

    /// The same body identity at another execution stage.
    pub fn with_stage(&self, stage: ExecutableStage) -> Self {
        Self::from(ExecutableBodyIdentity {
            stage,
            ..self.identity().clone()
        })
    }

    /// Source-owned identity for a callable body, without its execution stage
    /// or process-local semantic universe.
    pub fn callable_identity(&self) -> Option<jai_semantic_model::ExecutableCallableIdentity> {
        Some(jai_semantic_model::ExecutableCallableIdentity {
            origin: self.callable_origin()?,
            specialization: self.specialization.as_ref().map(|specialization| {
                jai_semantic_model::ExecutableCallableSpecialization {
                    substitution: specialization.substitution.clone(),
                    specialization: specialization.specialization.clone(),
                    body_bindings: specialization.body_bindings.clone(),
                    body_version: specialization.body_version.clone(),
                }
            }),
        })
    }

    pub fn callable_origin(&self) -> Option<jai_semantic_model::ExecutableCallableOrigin> {
        Some(match &self.origin {
            ExecutableBodyOrigin::Declaration {
                provider,
                body_slot,
                body_fingerprint,
            } => jai_semantic_model::ExecutableCallableOrigin::Declaration {
                provider: *provider,
                body_slot: *body_slot,
                body_fingerprint: *body_fingerprint,
            },
            ExecutableBodyOrigin::GeneratedLambda {
                source,
                expression_slot,
                expression_fingerprint,
            } => jai_semantic_model::ExecutableCallableOrigin::GeneratedLambda {
                source: *source,
                expression_slot: *expression_slot,
                expression_fingerprint: *expression_fingerprint,
            },
            ExecutableBodyOrigin::GeneratedInitializer {
                source,
                target,
                target_fingerprint,
                initializer_fingerprint,
            } => jai_semantic_model::ExecutableCallableOrigin::GeneratedInitializer {
                source: *source,
                target: *target,
                target_fingerprint: *target_fingerprint,
                initializer_fingerprint: *initializer_fingerprint,
            },
            ExecutableBodyOrigin::Graph {
                source,
                operation,
                purpose: GraphBodyPurpose::Callable,
            } => jai_semantic_model::ExecutableCallableOrigin::Graph {
                source: *source,
                operation: Arc::new(operation.clone()),
            },
            ExecutableBodyOrigin::CallerSensitive {
                source_identity,
                caller_fingerprint,
                instruction,
                base_fingerprint,
            } => jai_semantic_model::ExecutableCallableOrigin::CallerSensitive {
                source_identity: *source_identity,
                caller_fingerprint: *caller_fingerprint,
                instruction: instruction.0,
                base_fingerprint: *base_fingerprint,
            },
            ExecutableBodyOrigin::GeneratedEntryWrapper { .. }
            | ExecutableBodyOrigin::WorkspaceTypeTable
            | ExecutableBodyOrigin::Synthetic { .. }
            | ExecutableBodyOrigin::Graph {
                purpose: GraphBodyPurpose::Synthetic(_),
                ..
            } => return None,
        })
    }

    /// Rebind a source-owned callable to one semantic universe and execution
    /// stage without recovering its owner from a linker symbol.
    pub fn from_callable_identity(
        identity: &jai_semantic_model::ExecutableCallableIdentity,
        universe: SemanticUniverseId,
        stage: ExecutableStage,
    ) -> Self {
        let origin = match &identity.origin {
            jai_semantic_model::ExecutableCallableOrigin::Declaration {
                provider,
                body_slot,
                body_fingerprint,
            } => ExecutableBodyOrigin::Declaration {
                provider: *provider,
                body_slot: *body_slot,
                body_fingerprint: *body_fingerprint,
            },
            jai_semantic_model::ExecutableCallableOrigin::GeneratedLambda {
                source,
                expression_slot,
                expression_fingerprint,
            } => ExecutableBodyOrigin::GeneratedLambda {
                source: *source,
                expression_slot: *expression_slot,
                expression_fingerprint: *expression_fingerprint,
            },
            jai_semantic_model::ExecutableCallableOrigin::GeneratedInitializer {
                source,
                target,
                target_fingerprint,
                initializer_fingerprint,
            } => ExecutableBodyOrigin::GeneratedInitializer {
                source: *source,
                target: *target,
                target_fingerprint: *target_fingerprint,
                initializer_fingerprint: *initializer_fingerprint,
            },
            jai_semantic_model::ExecutableCallableOrigin::Graph { source, operation } => {
                ExecutableBodyOrigin::Graph {
                    source: *source,
                    operation: operation.as_ref().clone(),
                    purpose: GraphBodyPurpose::Callable,
                }
            },
            jai_semantic_model::ExecutableCallableOrigin::CallerSensitive {
                source_identity,
                caller_fingerprint,
                instruction,
                base_fingerprint,
            } => ExecutableBodyOrigin::CallerSensitive {
                source_identity: *source_identity,
                caller_fingerprint: *caller_fingerprint,
                instruction: InstId(*instruction),
                base_fingerprint: *base_fingerprint,
            },
        };
        Self::from(ExecutableBodyIdentity {
            universe,
            origin,
            stage,
            specialization: identity.specialization.as_ref().map(|specialization| {
                ExecutableSpecialization {
                    substitution: specialization.substitution.clone(),
                    specialization: specialization.specialization.clone(),
                    body_bindings: specialization.body_bindings.clone(),
                    body_version: specialization.body_version.clone(),
                }
            }),
        })
    }
}

impl std::ops::Deref for ExecutableBodyKey {
    type Target = ExecutableBodyIdentity;

    fn deref(&self) -> &ExecutableBodyIdentity {
        &self.0.identity
    }
}

impl std::fmt::Debug for ExecutableBodyKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.identity().fmt(formatter)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use jai_base::{SourceRevision, UnitId, UnitInstanceFingerprint};

    use super::*;

    fn source(revision: u64) -> ExecutableSourceIdentity {
        ExecutableSourceIdentity {
            owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                unit: UnitId(7),
                instance: UnitInstanceFingerprint([3; 32]),
            }),
            revision: SourceRevision(revision),
        }
    }

    fn provider(
        source: ExecutableSourceIdentity,
        declaration_slot: u32,
    ) -> ExecutableProviderDeclaration {
        ExecutableProviderDeclaration {
            source,
            declaration_slot,
            declaration_fingerprint: [5; 32],
        }
    }

    fn declaration_origin(
        source: ExecutableSourceIdentity,
        provider_slot: u32,
        body_slot: u32,
    ) -> ExecutableBodyOrigin {
        ExecutableBodyOrigin::Declaration {
            provider: provider(source, provider_slot),
            body_slot,
            body_fingerprint: [9; 32],
        }
    }

    fn key(
        universe: SemanticUniverseId,
        origin: ExecutableBodyOrigin,
        stage: ExecutableStage,
    ) -> ExecutableBodyKey {
        ExecutableBodyKey::from(ExecutableBodyIdentity {
            universe,
            origin,
            stage,
            specialization: None,
        })
    }

    #[test]
    fn declaration_keys_track_slots_revisions_universes_and_stages() {
        let base_source = source(1);
        let universe = SemanticUniverseId::fresh();
        let base = key(
            universe,
            declaration_origin(base_source, 4, 8),
            ExecutableStage::Runtime,
        );

        assert_eq!(base, base.clone());
        assert_ne!(
            base,
            key(
                universe,
                declaration_origin(base_source, 4, 9),
                ExecutableStage::Runtime,
            )
        );
        assert_ne!(
            base,
            key(
                universe,
                declaration_origin(source(2), 4, 8),
                ExecutableStage::Runtime,
            )
        );
        assert_ne!(
            base,
            key(
                SemanticUniverseId::fresh(),
                declaration_origin(base_source, 4, 8),
                ExecutableStage::Runtime,
            )
        );
        assert_ne!(
            base,
            key(
                universe,
                declaration_origin(base_source, 4, 8),
                ExecutableStage::CompileTime,
            )
        );
    }

    #[test]
    fn generated_and_synthetic_keys_track_local_occurrences_and_purposes() {
        let source = source(1);
        let universe = SemanticUniverseId::fresh();
        let generated = |expression_slot| {
            key(
                universe,
                ExecutableBodyOrigin::GeneratedLambda {
                    source,
                    expression_slot,
                    expression_fingerprint: [11; 32],
                },
                ExecutableStage::Runtime,
            )
        };
        assert_ne!(generated(2), generated(3));

        let purposes = [
            SyntheticExpressionPurpose::CompileTimeCall,
            SyntheticExpressionPurpose::Print,
            SyntheticExpressionPurpose::Format,
        ];
        let count = purposes.len();
        let keys = purposes
            .iter()
            .copied()
            .map(|purpose| {
                key(
                    universe,
                    ExecutableBodyOrigin::Synthetic {
                        source,
                        purpose,
                        occurrence_slot: SyntheticExpressionSlot::Expression(17),
                        occurrence_fingerprint: [13; 32],
                    },
                    ExecutableStage::CompileTime,
                )
            })
            .collect::<BTreeSet<_>>();
        assert_eq!(keys.len(), count);

        let expression = key(
            universe,
            ExecutableBodyOrigin::Synthetic {
                source,
                purpose: SyntheticExpressionPurpose::CompileTimeCall,
                occurrence_slot: SyntheticExpressionSlot::Expression(17),
                occurrence_fingerprint: [13; 32],
            },
            ExecutableStage::CompileTime,
        );
        let statement = key(
            universe,
            ExecutableBodyOrigin::Synthetic {
                source,
                purpose: SyntheticExpressionPurpose::CompileTimeCall,
                occurrence_slot: SyntheticExpressionSlot::Statement(17),
                occurrence_fingerprint: [13; 32],
            },
            ExecutableStage::CompileTime,
        );
        assert_ne!(expression, statement);
    }

    #[test]
    fn selected_default_activations_have_distinct_local_body_keys() {
        let source = source(1);
        let universe = SemanticUniverseId::fresh();
        let selected = |activation| {
            key(
                universe,
                ExecutableBodyOrigin::Synthetic {
                    source,
                    purpose: SyntheticExpressionPurpose::CallerDefault {
                        caller: source,
                        caller_occurrence: [17; 32],
                        activation: SemanticFingerprint([activation; 32]),
                    },
                    occurrence_slot: SyntheticExpressionSlot::Expression(2),
                    occurrence_fingerprint: [19; 32],
                },
                ExecutableStage::CompileTime,
            )
        };
        assert_ne!(selected(1), selected(2));
    }

    #[test]
    fn generated_initializer_keys_track_exact_target_type_ids() {
        let source = jai_semantic_model::InitializerSource::Authored(source(1));
        let universe = SemanticUniverseId::fresh();
        let fingerprint = SemanticFingerprint([17; 32]);
        let first = key(
            universe,
            ExecutableBodyOrigin::GeneratedInitializer {
                source,
                target: TypeId(1),
                target_fingerprint: fingerprint,
                initializer_fingerprint: SemanticFingerprint([18; 32]),
            },
            ExecutableStage::Runtime,
        );
        let second = key(
            universe,
            ExecutableBodyOrigin::GeneratedInitializer {
                source,
                target: TypeId(2),
                target_fingerprint: fingerprint,
                initializer_fingerprint: SemanticFingerprint([18; 32]),
            },
            ExecutableStage::Runtime,
        );

        assert_ne!(first, second);
    }

    #[test]
    fn generated_initializer_keys_track_callable_shape() {
        let source = jai_semantic_model::InitializerSource::Authored(source(1));
        let universe = SemanticUniverseId::fresh();
        let target = TypeId(1);
        let fingerprint = SemanticFingerprint([17; 32]);
        let context_free = key(
            universe,
            ExecutableBodyOrigin::GeneratedInitializer {
                source,
                target,
                target_fingerprint: fingerprint,
                initializer_fingerprint: SemanticFingerprint([18; 32]),
            },
            ExecutableStage::Runtime,
        );
        let contextful = key(
            universe,
            ExecutableBodyOrigin::GeneratedInitializer {
                source,
                target,
                target_fingerprint: fingerprint,
                initializer_fingerprint: SemanticFingerprint([19; 32]),
            },
            ExecutableStage::Runtime,
        );
        assert_ne!(context_free, contextful);
    }
}
