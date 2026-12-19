//! Stable declaration ownership and universe-qualified semantic product inputs.
//! Syntax issues local ordinals; semantic admission supplies the universe.

use std::sync::Arc;

use jai_base::{FileId, SourceOwnerIdentity, UnitId, UnitInstanceFingerprint};

use crate::{
    GeneratedDeclarationOwner, GenericBinderOwnerKey, SemanticFingerprint, SemanticUniverseId,
};

/// Why a source identity or generation operation could not be admitted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeclarationIdentityError {
    /// The source's u32 declaration-ordinal domain has no remaining identity.
    OrdinalExhausted {
        source: SourceOwnerIdentity<UnitId>,
        file: FileId,
    },
    /// A declaration birth was requested before source admission.
    BirthBeforeAdmission,
    /// Source births were admitted more than once.
    BirthsAlreadyAdmitted,
    /// A generation operation was reserved after source admission.
    OperationAfterAdmission,
    /// An operation proposal belongs to another source file.
    OperationOwnerMismatch {
        expected_source: SourceOwnerIdentity<UnitId>,
        expected_file: FileId,
        actual_source: SourceOwnerIdentity<UnitId>,
        actual_file: FileId,
    },
    /// An operation proposal does not continue the accepted source cursor.
    OperationOutOfOrder { expected: u64, observed: u64 },
    /// The graph binder is not in the insertion's actual selected Code value.
    GeneratedGraphMismatch,
    /// The selected graph occurrence does not introduce a declaration.
    NotGraphBinder,
    /// A fresh binder group named the same incoming graph occurrence twice.
    RepeatedGraphBinder,
}

impl std::fmt::Display for DeclarationIdentityError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{self:?}")
    }
}

impl std::error::Error for DeclarationIdentityError {}

/// An ordinal issued in a source owner's declaration domain, never an arena row.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LogicalDeclarationId(u32);

impl LogicalDeclarationId {
    /// The ordinal's numeric presentation; it cannot reconstruct an identity.
    pub const fn ordinal(self) -> u32 {
        self.0
    }
}

/// The original source's accepted declaration and operation cursor.
///
/// Successors retain the source owner and start after the preceding issued range.
/// Clones propose births privately; accepting a successor establishes its range.
#[derive(Clone, Debug)]
pub struct DeclarationIdentityIssuer {
    source: SourceOwnerIdentity<(UnitId, FileNamespaceId)>,
    file: FileId,
    domain: Arc<()>,
    start: u64,
    next: u64,
}

impl DeclarationIdentityIssuer {
    /// Begin issuance when a source owner is first admitted.
    pub fn new(source: SourceOwnerIdentity<(UnitId, FileNamespaceId)>, file: FileId) -> Self {
        Self {
            source,
            file,
            domain: Arc::new(()),
            start: 0,
            next: 0,
        }
    }

    pub fn same_domain(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.domain, &other.domain)
    }

    pub fn successor(&self) -> Self {
        Self {
            start: self.next,
            ..self.clone()
        }
    }

    pub fn follows(&self, predecessor: &Self) -> bool {
        self.same_domain(predecessor) && self.start == predecessor.next
    }

    /// Issue a fresh identity in this source owner; callers cannot choose its ordinal.
    ///
    /// Returns `OrdinalExhausted` when the u32 ordinal domain is exhausted.
    /// Failure leaves the issuer cursor unchanged.
    pub fn issue(&mut self) -> Result<LogicalDeclarationIdentity, DeclarationIdentityError> {
        let ordinal =
            u32::try_from(self.next).map_err(|_| DeclarationIdentityError::OrdinalExhausted {
                source: self.source.map_instance(|(unit, _)| unit),
                file: self.file,
            })?;
        self.next += 1;
        Ok(LogicalDeclarationIdentity {
            source: self.source.map_instance(|(unit, _)| unit),
            file: self.file,
            owner: LogicalDeclarationOwner::Source(self.source.map_instance(|(_, owner)| owner)),
            declaration: LogicalDeclarationId(ordinal),
        })
    }

    /// Issue a source-root item, distinct from every declaration in that source.
    pub fn issue_source_identity(
        &mut self,
    ) -> Result<LogicalSourceIdentity, DeclarationIdentityError> {
        self.issue().map(LogicalSourceIdentity)
    }

    /// Issue one operation identity in this source's generation domain.
    ///
    /// The producer must belong to this source file. Failure leaves the cursor
    /// unchanged.
    pub fn issue_generation_operation(
        &mut self,
        producer: GenerationOperationOwner,
    ) -> Result<GenerationOperationIdentity, DeclarationIdentityError> {
        self.validate_operation_producer(&producer)?;
        let operation = self.issue()?.declaration();
        Ok(GenerationOperationIdentity {
            producer,
            operation: GenerationOperationId(operation.ordinal()),
        })
    }

    /// Issue source operations as one cursor transaction.
    pub fn issue_generation_operations(
        &mut self,
        producers: &[GenerationOperationOwner],
    ) -> Result<Vec<GenerationOperationIdentity>, DeclarationIdentityError> {
        let mut accepted = self.clone();
        let operations = producers
            .iter()
            .cloned()
            .map(|producer| accepted.issue_generation_operation(producer))
            .collect::<Result<Vec<_>, _>>()?;
        self.next = accepted.next;
        Ok(operations)
    }

    /// Admit an operation proposal using this owner's accepted cursor.
    ///
    /// Earlier retained proposals are accepted without advancing; new proposals
    /// must continue the cursor in order. A rejected proposal leaves it unchanged.
    pub fn admit_operation(
        &mut self,
        operation: &GenerationOperationIdentity,
    ) -> Result<(), DeclarationIdentityError> {
        self.admit_operations(std::slice::from_ref(operation))
    }

    /// Admit source operations as one cursor transaction.
    pub fn admit_operations(
        &mut self,
        operations: &[GenerationOperationIdentity],
    ) -> Result<(), DeclarationIdentityError> {
        let mut accepted = self.clone();
        for operation in operations {
            accepted.admit_operation_in_place(operation)?;
        }
        self.next = accepted.next;
        Ok(())
    }

    fn admit_operation_in_place(
        &mut self,
        operation: &GenerationOperationIdentity,
    ) -> Result<(), DeclarationIdentityError> {
        self.validate_operation_producer(&operation.producer)?;
        let observed = u64::from(operation.operation.ordinal());
        if observed < self.start {
            return Ok(());
        }
        if observed != self.next {
            return Err(DeclarationIdentityError::OperationOutOfOrder {
                expected: self.next,
                observed,
            });
        }
        self.issue().map(|_| ())
    }

    fn validate_operation_producer(
        &self,
        producer: &GenerationOperationOwner,
    ) -> Result<(), DeclarationIdentityError> {
        let source = self.source.map_instance(|(unit, _)| unit);
        if (producer.source_owner(), producer.file()) != (source, self.file) {
            return Err(DeclarationIdentityError::OperationOwnerMismatch {
                expected_source: source,
                expected_file: self.file,
                actual_source: producer.source_owner(),
                actual_file: producer.file(),
            });
        }
        Ok(())
    }
}

/// Introduces lexical instances from one retained generation result.
pub struct GeneratedDeclarationIssuer {
    owner: Arc<GeneratedDeclarationOwner>,
}

impl GeneratedDeclarationIssuer {
    pub fn new(owner: Arc<GeneratedDeclarationOwner>) -> Self {
        Self { owner }
    }

    /// Introduce a new lexical instance in its destination's issued birth.
    /// The source item supplies the output slot; the destination birth supplies
    /// the owning unit and file. Neither can be reconstructed from arena rows.
    pub fn introduce(
        &self,
        birth: &LogicalDeclarationIdentity,
        original: &LogicalDeclarationIdentity,
    ) -> LogicalDeclarationIdentity {
        LogicalDeclarationIdentity {
            source: birth.source,
            file: birth.file,
            owner: LogicalDeclarationOwner::Generated(Arc::clone(&self.owner)),
            declaration: original.declaration,
        }
    }

    /// Introduce a fresh graph declaration without inventing a source binder.
    ///
    /// The actual insertion owns the selected joint graph root. Its incoming
    /// role path becomes retained output correspondence; the destination birth
    /// supplies a fresh local identity, never a serialized graph ordinal.
    pub fn introduce_graph(
        &self,
        birth: &LogicalDeclarationIdentity,
        occurrence: &crate::GeneratedGraphOccurrence,
    ) -> Result<LogicalDeclarationIdentity, DeclarationIdentityError> {
        if self.owner.code.as_ref() != Some(occurrence.root()) {
            return Err(DeclarationIdentityError::GeneratedGraphMismatch);
        }
        let (_, node) = occurrence.node();
        // Code exposes implicit it/it_index as the For's iterator identifier
        // roles, and $T births through the schema's defining-polymorph flag.
        // Other identifier uses do not acquire a declaration by being selected.
        let binder = node.kind == jai_codetree::CodeNodeKind::Declaration
            || node.kind == jai_codetree::CodeNodeKind::Ident
                && (matches!(
                    occurrence.path().last(),
                    Some(
                        jai_codetree::CodeChildRole::ForValueIdentifier
                            | jai_codetree::CodeChildRole::ForIndexIdentifier
                    )
                ) || node.metadata.defines_polymorph());
        if !binder {
            return Err(DeclarationIdentityError::NotGraphBinder);
        }
        let mut owner = self.owner.as_ref().clone();
        owner
            .output_path
            .push(GeneratedOutputSlot::Graph(occurrence.clone()));
        Ok(LogicalDeclarationIdentity {
            source: birth.source,
            file: birth.file,
            owner: LogicalDeclarationOwner::Generated(Arc::new(owner)),
            declaration: birth.declaration,
        })
    }
}

/// The original file/module instance that owns a declaration ordinal.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FileNamespaceId {
    Instance(UnitInstanceFingerprint),
    Standalone { unit: UnitId, file: FileId },
}

/// Source ownership or the exact inputs of one generative introduction.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LogicalDeclarationOwner {
    Source(SourceOwnerIdentity<FileNamespaceId>),
    Generated(Arc<GeneratedDeclarationOwner>),
}

/// An issued source-root item, with no declaration or arena-row interpretation.
///
/// Source roots use the source owner's existing birth sequence and survive its
/// admitted successors. Only the source issuer can construct one.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LogicalSourceIdentity(LogicalDeclarationIdentity);

impl LogicalSourceIdentity {
    /// The source ownership domain that issued this root.
    pub const fn source_owner(&self) -> SourceOwnerIdentity<UnitId> {
        self.0.source_owner()
    }
    /// Whether this source issuer owns the declaration, independently of its
    /// arena row or the current source revision.
    pub fn owns_declaration(&self, declaration: &LogicalDeclarationIdentity) -> bool {
        self.0.unit() == declaration.unit()
            && self.0.file() == declaration.file()
            && self.0.owner() == declaration.owner()
    }
    /// The source unit that issued this root.
    pub const fn unit(&self) -> Option<UnitId> {
        self.0.unit()
    }

    /// The source file that issued this root.
    pub const fn file(&self) -> FileId {
        self.0.file()
    }
}

/// The lexical owner that issued an operation, including file-scope operations.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GenerationOperationOwner {
    /// An operation belonging to a real source declaration.
    Declaration(LogicalDeclarationIdentity),
    /// An operation outside any declaration, owned by its source root.
    Source(LogicalSourceIdentity),
}

impl GenerationOperationOwner {
    /// The enclosing declaration, absent for a file-scope operation.
    pub const fn declaration(&self) -> Option<&LogicalDeclarationIdentity> {
        match self {
            Self::Declaration(declaration) => Some(declaration),
            Self::Source(_) => None,
        }
    }

    /// The source unit whose issuer owns the operation.
    pub const fn unit(&self) -> Option<UnitId> {
        match self {
            Self::Declaration(declaration) => declaration.unit(),
            Self::Source(source) => source.unit(),
        }
    }

    /// The exact instance or template source that issued the operation.
    pub const fn source_owner(&self) -> SourceOwnerIdentity<UnitId> {
        match self {
            Self::Declaration(declaration) => declaration.source_owner(),
            Self::Source(source) => source.source_owner(),
        }
    }

    /// The source file whose issuer owns the operation.
    pub const fn file(&self) -> FileId {
        match self {
            Self::Declaration(declaration) => declaration.file(),
            Self::Source(source) => source.file(),
        }
    }
}

/// An operation ordinal issued by its original logical source owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GenerationOperationId(u32);

impl GenerationOperationId {
    /// The ordinal's numeric presentation; it cannot reconstruct an operation identity.
    pub const fn ordinal(self) -> u32 {
        self.0
    }
}

/// A source-issued operation identity retained when its expression moves arenas.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GenerationOperationIdentity {
    producer: GenerationOperationOwner,
    operation: GenerationOperationId,
}

impl GenerationOperationIdentity {
    pub const fn producer(&self) -> &GenerationOperationOwner {
        &self.producer
    }

    pub const fn operation(&self) -> GenerationOperationId {
        self.operation
    }
}

/// A structural output occurrence within one generator's retained plan.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GeneratedOutputSlot {
    /// The source-qualified original declaration selected by the operation.
    Source(LogicalDeclarationIdentity),
    /// A fresh binder selected through actual graph roles, with no source binder.
    Graph(crate::GeneratedGraphOccurrence),
}

/// A declaration's issued identity, independent of its current arena or revision.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LogicalDeclarationIdentity {
    source: SourceOwnerIdentity<UnitId>,
    file: FileId,
    owner: LogicalDeclarationOwner,
    declaration: LogicalDeclarationId,
}

impl LogicalDeclarationIdentity {
    /// Return a unit only for an established instance source.
    pub const fn unit(&self) -> Option<UnitId> {
        self.source.instance()
    }
    /// Source ownership independent of the current arena and source revision.
    pub const fn source_owner(&self) -> SourceOwnerIdentity<UnitId> {
        self.source
    }
    pub const fn file(&self) -> FileId {
        self.file
    }
    pub const fn owner(&self) -> &LogicalDeclarationOwner {
        &self.owner
    }
    pub const fn declaration(&self) -> LogicalDeclarationId {
        self.declaration
    }

    /// Admit a syntax identity into its owning semantic universe.
    pub const fn in_universe(self, universe: SemanticUniverseId) -> SemanticDeclarationIdentity {
        SemanticDeclarationIdentity {
            universe,
            declaration: self,
        }
    }

    pub fn generic_binder_owner_key(&self) -> GenericBinderOwnerKey {
        GenericBinderOwnerKey::from_local_fingerprint(SemanticFingerprint(self.generic_owner_key()))
    }

    pub fn generic_owner_key(&self) -> [u8; 32] {
        let LogicalDeclarationOwner::Source(owner) = &self.owner else {
            return crate::fingerprint::local_fingerprint(
                b"jai-generated-logical-declaration-v1\0",
                self,
            )
            .0;
        };
        let SourceOwnerIdentity::Instance(owner) = owner else {
            return crate::fingerprint::local_fingerprint(
                b"jai-template-logical-declaration-v1\0",
                self,
            )
            .0;
        };
        let Some(unit) = self.unit() else {
            unreachable!("an instance namespace has an instance source");
        };
        let mut identity = Vec::with_capacity(64);
        identity.extend_from_slice(b"jai-hir-logical-declaration-v1\0");
        identity.extend_from_slice(&unit.0.to_le_bytes());
        identity.extend_from_slice(&self.file.0.to_le_bytes());
        match owner {
            FileNamespaceId::Instance(instance) => {
                identity.push(1);
                identity.extend_from_slice(&instance.as_bytes());
            },
            FileNamespaceId::Standalone { unit, file } => {
                identity.push(0);
                identity.extend_from_slice(&unit.0.to_le_bytes());
                identity.extend_from_slice(&file.0.to_le_bytes());
            },
        }
        identity.extend_from_slice(&self.declaration.0.to_le_bytes());
        *blake3::hash(&identity).as_bytes()
    }
}

/// One logical declaration in one semantic universe. Cross-workspace transfer
/// must establish a destination identity rather than reuse this key.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SemanticDeclarationIdentity {
    pub universe: SemanticUniverseId,
    pub declaration: LogicalDeclarationIdentity,
}

impl SemanticDeclarationIdentity {
    /// Qualify the complete, family-specific inputs of an immutable product.
    pub const fn product<I>(self, inputs: I) -> DeclarationProductKey<I> {
        DeclarationProductKey {
            declaration: self,
            inputs,
        }
    }
}

/// A product's owner and complete input version are separate facts.
///
/// `I` belongs to the product family and includes its relevant syntax, selected
/// dependencies, instance, target and options. Changing those inputs does not
/// reissue the declaration. Retained old products keep their original key.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DeclarationProductKey<I> {
    pub declaration: SemanticDeclarationIdentity,
    pub inputs: I,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_operations_retain_their_owner_without_a_declaration() {
        let namespace = FileNamespaceId::Standalone {
            unit: UnitId(3),
            file: FileId(7),
        };
        let mut issuer = DeclarationIdentityIssuer::new(
            SourceOwnerIdentity::Instance((UnitId(3), namespace)),
            FileId(7),
        );
        let source = issuer.issue_source_identity().unwrap();
        let owner = GenerationOperationOwner::Source(source.clone());
        assert_eq!(owner.declaration(), None);
        assert_eq!((owner.unit(), owner.file()), (Some(UnitId(3)), FileId(7)));
        let mut successor = issuer.successor();
        let operation = issuer.issue_generation_operation(owner.clone()).unwrap();
        successor.admit_operation(&operation).unwrap();
        assert_eq!(successor.next, issuer.next);
        assert_eq!(operation.producer(), &owner);

        let declaration = successor.issue().unwrap();
        let declaration_owner = GenerationOperationOwner::Declaration(declaration.clone());
        let nested = successor
            .issue_generation_operation(declaration_owner.clone())
            .unwrap();
        assert_eq!(nested.producer().declaration(), Some(&declaration));
        assert_ne!(nested.producer(), operation.producer());
        assert_ne!(nested.operation(), operation.operation());

        let mut foreign = DeclarationIdentityIssuer::new(
            SourceOwnerIdentity::Instance((UnitId(4), FileNamespaceId::Standalone {
                unit: UnitId(4),
                file: FileId(7),
            })),
            FileId(7),
        );
        let foreign_owner =
            GenerationOperationOwner::Source(foreign.issue_source_identity().unwrap());
        let before = successor.next;
        assert!(matches!(
            successor.issue_generation_operation(foreign_owner),
            Err(DeclarationIdentityError::OperationOwnerMismatch { .. })
        ));
        assert_eq!(successor.next, before);
    }

    #[test]
    fn identity_and_operation_admission_failures_preserve_the_cursor() {
        let namespace = FileNamespaceId::Standalone {
            unit: UnitId(3),
            file: FileId(7),
        };
        let mut producer_issuer = DeclarationIdentityIssuer::new(
            SourceOwnerIdentity::Instance((UnitId(3), namespace)),
            FileId(7),
        );
        let producer = GenerationOperationOwner::Declaration(
            producer_issuer.issue().expect("producer identity"),
        );
        let mut receiver = producer_issuer.clone();
        let operations = (0..2)
            .map(|_| {
                producer_issuer
                    .issue_generation_operation(producer.clone())
                    .expect("source operation")
            })
            .collect::<Vec<_>>();

        assert_eq!(
            receiver.admit_operations(&[operations[0].clone(), {
                let mut later_issuer = producer_issuer.clone();
                later_issuer
                    .issue_generation_operation(producer.clone())
                    .expect("later source operation")
            }]),
            Err(DeclarationIdentityError::OperationOutOfOrder {
                expected: 2,
                observed: 3,
            })
        );
        assert_eq!(receiver.next, 1);
        receiver
            .admit_operations(&operations)
            .expect("accepted source operations");
        assert_eq!(receiver.next, 3);

        let mut foreign = DeclarationIdentityIssuer::new(
            SourceOwnerIdentity::Instance((UnitId(4), FileNamespaceId::Standalone {
                unit: UnitId(4),
                file: FileId(7),
            })),
            FileId(7),
        );
        let foreign_producer = GenerationOperationOwner::Declaration(
            foreign.issue().expect("foreign source declaration"),
        );
        let before = producer_issuer.next;
        assert!(matches!(
            producer_issuer.issue_generation_operation(foreign_producer),
            Err(DeclarationIdentityError::OperationOwnerMismatch { .. })
        ));
        assert_eq!(producer_issuer.next, before);
    }

    #[test]
    fn exhausted_source_ordinal_is_reported_without_wrapping() {
        let mut issuer = DeclarationIdentityIssuer::new(
            SourceOwnerIdentity::Instance((UnitId(3), FileNamespaceId::Standalone {
                unit: UnitId(3),
                file: FileId(7),
            })),
            FileId(7),
        );
        issuer.next = u64::from(u32::MAX) + 1;
        assert_eq!(
            issuer.issue(),
            Err(DeclarationIdentityError::OrdinalExhausted {
                source: SourceOwnerIdentity::Instance(UnitId(3)),
                file: FileId(7),
            })
        );
        assert_eq!(issuer.next, u64::from(u32::MAX) + 1);
    }

    #[test]
    fn generated_introduction_retains_destination_birth_and_original_output_slot() {
        let mut source = DeclarationIdentityIssuer::new(
            SourceOwnerIdentity::Instance((UnitId(1), FileNamespaceId::Standalone {
                unit: UnitId(1),
                file: FileId(11),
            })),
            FileId(11),
        );
        let producer = GenerationOperationOwner::Declaration(
            source.issue().expect("source producer identity"),
        );
        let original = source.issue().expect("source output identity");
        let operation = source
            .issue_generation_operation(producer.clone())
            .expect("source generation operation");
        let birth = DeclarationIdentityIssuer::new(
            SourceOwnerIdentity::Instance((UnitId(2), FileNamespaceId::Standalone {
                unit: UnitId(2),
                file: FileId(22),
            })),
            FileId(22),
        )
        .issue()
        .expect("destination birth identity");
        let owner = Arc::new(GeneratedDeclarationOwner {
            producer: producer.clone(),
            operation,
            signature_route: Vec::new(),
            code: None,
            enclosing: None,
            output_path: vec![GeneratedOutputSlot::Source(original.clone())],
            inputs: Vec::new(),
        });
        let generated =
            GeneratedDeclarationIssuer::new(Arc::clone(&owner)).introduce(&birth, &original);
        assert_eq!(
            (generated.unit(), generated.file()),
            (birth.unit(), birth.file())
        );
        assert_eq!(generated.declaration(), original.declaration());
        assert_eq!(
            generated.owner(),
            &LogicalDeclarationOwner::Generated(owner)
        );
        assert_ne!(generated, original);
        assert_ne!(generated, birth);
    }
}
