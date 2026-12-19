//! Own arguments and source-qualified enclosing inputs of aggregate instances.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::{
    ExecutableCallableIdentity, ExecutableProviderDeclaration, LogicalDeclarationIdentity,
    LogicalScopeIdentity, SemanticInputReceipt, SemanticUniverseId, Substitution, SubstitutionKey,
};

/// The phase and original immutable context of one issued canonical instance.
///
/// The store index, reservation and definition share this same context allocation.
/// Freezing a definition must not reduce its identity to the lookup digest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct AggregateInstanceMetadata {
    phase: AggregateInstancePhase,
    context: Arc<AggregateConstructionContext>,
}

/// A finalized instance retains the exact input closure that published it.
#[derive(Clone, Debug)]
enum AggregateInstancePhase {
    Constructor(super::AggregateInstanceKey),
    Constructing(super::AggregateInstanceKey),
    Finalized {
        key: super::AggregateInstanceKey,
        inputs: Arc<super::instantiation::AggregateFinalizationInputs>,
    },
    Failed(super::AggregateInstanceKey),
}

impl PartialEq for AggregateInstancePhase {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Constructor(left), Self::Constructor(right))
            | (Self::Constructing(left), Self::Constructing(right))
            | (Self::Failed(left), Self::Failed(right)) => left == right,
            (
                Self::Finalized {
                    key: left,
                    inputs: left_inputs,
                },
                Self::Finalized {
                    key: right,
                    inputs: right_inputs,
                },
            ) => left == right && left_inputs.same_records(right_inputs),
            _ => false,
        }
    }
}

impl Eq for AggregateInstancePhase {}

impl AggregateInstanceMetadata {
    pub(super) fn constructor(
        key: super::AggregateInstanceKey,
        context: Arc<AggregateConstructionContext>,
    ) -> Self {
        Self {
            phase: AggregateInstancePhase::Constructor(key),
            context,
        }
    }

    pub(super) fn constructing(
        key: super::AggregateInstanceKey,
        context: Arc<AggregateConstructionContext>,
    ) -> Self {
        Self {
            phase: AggregateInstancePhase::Constructing(key),
            context,
        }
    }

    pub(super) fn state(&self) -> super::AggregateInstanceState {
        match &self.phase {
            AggregateInstancePhase::Constructor(key) => {
                super::AggregateInstanceState::Constructor(*key)
            },
            AggregateInstancePhase::Constructing(key) => {
                super::AggregateInstanceState::Constructing(*key)
            },
            AggregateInstancePhase::Finalized { key, .. } => {
                super::AggregateInstanceState::Finalized(*key)
            },
            AggregateInstancePhase::Failed(key) => super::AggregateInstanceState::Failed(*key),
        }
    }

    pub(super) fn context(&self) -> &AggregateConstructionContext {
        &self.context
    }

    pub(super) fn context_arc(&self) -> &Arc<AggregateConstructionContext> {
        &self.context
    }

    fn key(&self) -> super::AggregateInstanceKey {
        self.state().key()
    }

    pub(super) fn finalized(
        &self,
        inputs: Arc<super::instantiation::AggregateFinalizationInputs>,
    ) -> Self {
        Self {
            phase: AggregateInstancePhase::Finalized {
                key: self.key(),
                inputs,
            },
            context: Arc::clone(&self.context),
        }
    }

    pub(super) fn finalization_inputs(
        &self,
    ) -> Option<&Arc<super::instantiation::AggregateFinalizationInputs>> {
        match &self.phase {
            AggregateInstancePhase::Finalized { inputs, .. } => Some(inputs),
            AggregateInstancePhase::Constructor(_)
            | AggregateInstancePhase::Constructing(_)
            | AggregateInstancePhase::Failed(_) => None,
        }
    }

    pub(super) fn failed(&self) -> Self {
        Self {
            phase: AggregateInstancePhase::Failed(self.key()),
            context: Arc::clone(&self.context),
        }
    }
}

/// One aggregate application's own formals and independent enclosing selection.
/// Record proofs remain retained inputs, separate from semantic equality.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AggregateConstructionContext {
    own: Substitution,
    enclosing: AggregateEnclosingContext,
}

/// Source-backed instances cannot lose their enclosing input by using the
/// source-less construction path. Store admission enforces this distinction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AggregateEnclosingContext {
    ContextFree,
    Source(Arc<CapturedAggregateContext>),
}

/// The original source birth and ordered lexical owner inputs of an application.
/// Empty owners describe a genuinely source-closed scope.
#[derive(Clone, Debug)]
pub struct CapturedAggregateContext {
    universe: SemanticUniverseId,
    definition: LogicalDeclarationIdentity,
    declaration: ExecutableProviderDeclaration,
    scope: LogicalScopeIdentity,
    /// Original source image against which every selected record is admitted.
    /// This is retained custody, not part of semantic instance equality.
    source: crate::SemanticSourceImage,
    selected: SemanticInputReceipt,
    owners: Vec<CapturedAggregateOwner>,
}

impl PartialEq for CapturedAggregateContext {
    fn eq(&self, other: &Self) -> bool {
        self.universe == other.universe
            && self.definition == other.definition
            && self.scope == other.scope
            && self.owners == other.owners
    }
}

impl Eq for CapturedAggregateContext {}

/// A logical source definition and its separately retained exact callable input.
/// The definition is issued with the HIR occurrence, not derived from the body.
/// Equality uses that definition and semantic specialization; execution-owner
/// allocation/version proofs remain in the selected payload, not the type key.
#[derive(Clone, Debug)]
pub struct CapturedProcedureIdentity {
    pub definition: LogicalDeclarationIdentity,
    pub selected: ExecutableCallableIdentity,
}

impl PartialEq for CapturedProcedureIdentity {
    fn eq(&self, other: &Self) -> bool {
        self.definition == other.definition
            && match (
                &self.selected.specialization,
                &other.selected.specialization,
            ) {
                (Some(left), Some(right)) => {
                    left.substitution == right.substitution
                        && left.specialization == right.specialization
                },
                (None, None) => true,
                _ => false,
            }
    }
}

impl Eq for CapturedProcedureIdentity {}

#[derive(Clone, Debug)]
pub enum CapturedAggregateOwner {
    /// An actual earlier-formal or final module selection, without portable naming.
    Module {
        bindings: Arc<crate::ModuleBindingProjectionInput>,
    },
    Procedure {
        selected: CapturedProcedureIdentity,
        procedure_literals: BTreeMap<SubstitutionKey, CapturedProcedureIdentity>,
    },
    Aggregate {
        definition: LogicalDeclarationIdentity,
        declaration: ExecutableProviderDeclaration,
        context: Arc<AggregateConstructionContext>,
    },
    /// Captured value/type bindings remain qualified by the original lexical
    /// source; graph node-name projection is not aggregate semantic identity.
    Code {
        lexical_scope: LogicalScopeIdentity,
        bindings: Arc<crate::CodeCaptureBindings>,
    },
}

impl PartialEq for CapturedAggregateOwner {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Module { bindings: left }, Self::Module { bindings: right }) => {
                left.key() == right.key()
            },
            (
                Self::Procedure {
                    selected: left,
                    procedure_literals: left_literals,
                },
                Self::Procedure {
                    selected: right,
                    procedure_literals: right_literals,
                },
            ) => left == right && left_literals == right_literals,
            (
                Self::Aggregate {
                    definition: left,
                    context: left_context,
                    ..
                },
                Self::Aggregate {
                    definition: right,
                    context: right_context,
                    ..
                },
            ) => left == right && left_context == right_context,
            (
                Self::Code {
                    lexical_scope: left_scope,
                    bindings: left,
                },
                Self::Code {
                    lexical_scope: right_scope,
                    bindings: right,
                },
            ) => {
                left_scope == right_scope
                    && left.values == right.values
                    && left.declaration_types == right.declaration_types
            },
            _ => false,
        }
    }
}

impl Eq for CapturedAggregateOwner {}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("aggregate instance construction failed: {self:?}")]
pub enum AggregateInstanceError {
    Inputs(crate::SemanticInputError),
    MissingTemplate,
    InvalidArguments,
    PendingInput,
    InvalidCapturedOwner,
    ProviderMismatch,
    DifferentOwner,
    IdentityCollision,
    InvalidInstance,
    IncompleteEnum,
    InvalidEnumBacking,
    InvalidEnumValue,
    EnumAlreadyCompleted,
}

impl CapturedAggregateContext {
    /// Associate genuine issued birth/scope identities with the original
    /// source image and record proof. The source-admission caller authenticates
    /// the declaration within that image; this boundary enforces its source,
    /// store, universe and target relationship.
    pub fn new(
        universe: SemanticUniverseId,
        definition: LogicalDeclarationIdentity,
        declaration: ExecutableProviderDeclaration,
        scope: LogicalScopeIdentity,
        source: crate::SemanticSourceImage,
        selected: SemanticInputReceipt,
        owners: Vec<CapturedAggregateOwner>,
    ) -> Result<Self, AggregateInstanceError> {
        if source.universe_id() != universe
            || source.owner_id() != selected.owner_id()
            || source.code_owner().is_none_or(|owner| {
                owner.file != scope.file()
                    || crate::ExecutableSourceIdentity::from(owner) != declaration.source
            })
            || scope.source_owner() != declaration.source.source_domain()
            || scope.source_owner() != definition.source_owner()
            || scope.file() != definition.file()
        {
            return Err(AggregateInstanceError::InvalidCapturedOwner);
        }
        for owner in &owners {
            match owner {
                CapturedAggregateOwner::Module { bindings }
                    if bindings.key().domain().universe != universe
                        || &bindings.key().domain().target != source.target() =>
                {
                    return Err(AggregateInstanceError::InvalidCapturedOwner);
                },
                CapturedAggregateOwner::Code {
                    lexical_scope,
                    bindings,
                } if lexical_scope.source_owner() != bindings.owner.source_domain()
                    || lexical_scope.file() != bindings.owner.file
                    || selected.owner_id() != bindings.store_owner =>
                {
                    return Err(AggregateInstanceError::InvalidCapturedOwner);
                },
                CapturedAggregateOwner::Aggregate {
                    definition,
                    declaration,
                    context,
                } if context.source_context().is_none_or(|parent| {
                    parent.universe() != universe
                        || parent.definition() != definition
                        || parent.scope().source_owner() != declaration.source.source_domain()
                }) =>
                {
                    return Err(AggregateInstanceError::InvalidCapturedOwner);
                },
                _ => {},
            }
            if let CapturedAggregateOwner::Procedure {
                selected,
                procedure_literals,
            } = owner
            {
                let Some(selected) = &selected.selected.specialization else {
                    return Err(AggregateInstanceError::InvalidCapturedOwner);
                };
                let literal_keys = selected
                    .substitution
                    .iter()
                    .filter_map(|entry| {
                        matches!(
                            entry.value.representation(),
                            crate::SubstitutionRepresentation::ProcedureLiteral(_)
                        )
                        .then_some(entry.key)
                    })
                    .collect::<Vec<_>>();
                if !literal_keys.iter().eq(procedure_literals.keys()) {
                    return Err(AggregateInstanceError::InvalidCapturedOwner);
                }
            }
        }
        Ok(Self {
            universe,
            definition,
            declaration,
            scope,
            source,
            selected,
            owners,
        })
    }

    pub fn universe(&self) -> SemanticUniverseId {
        self.universe
    }

    pub fn definition(&self) -> &LogicalDeclarationIdentity {
        &self.definition
    }

    pub fn declaration(&self) -> ExecutableProviderDeclaration {
        self.declaration
    }

    pub fn owners(&self) -> &[CapturedAggregateOwner] {
        &self.owners
    }

    /// Actual birth scope, independent of a foreign captured Code lexical scope.
    pub fn scope(&self) -> LogicalScopeIdentity {
        self.scope
    }

    /// Original record evidence; compatibility is checked separately from
    /// semantic context equality before an existing instance is reused.
    pub fn selected_inputs(&self) -> &SemanticInputReceipt {
        &self.selected
    }

    /// The actual immutable source image that issued this selection.
    pub fn source_image(&self) -> &crate::SemanticSourceImage {
        &self.source
    }
}

impl AggregateConstructionContext {
    /// Construct an application with no admitted lexical source namespace.
    /// Ownerless token provenance is allowed; a source-owned nominal birth is
    /// refused by the store rather than assigned an empty environment.
    pub fn context_free(own: Substitution) -> Self {
        Self {
            own,
            enclosing: AggregateEnclosingContext::ContextFree,
        }
    }

    /// Pair own formals with the original selected source environment.
    pub fn source(own: Substitution, enclosing: CapturedAggregateContext) -> Self {
        Self {
            own,
            enclosing: AggregateEnclosingContext::Source(Arc::new(enclosing)),
        }
    }

    /// Only this aggregate's formal arguments, excluding every enclosing owner.
    pub fn own_arguments(&self) -> &Substitution {
        &self.own
    }

    /// A new application under the same original enclosing selection.
    pub fn with_own_arguments(mut self, own: Substitution) -> Self {
        self.own = own;
        self
    }

    pub fn enclosing(&self) -> &AggregateEnclosingContext {
        &self.enclosing
    }

    pub fn source_context(&self) -> Option<&CapturedAggregateContext> {
        match &self.enclosing {
            AggregateEnclosingContext::ContextFree => None,
            AggregateEnclosingContext::Source(source) => Some(source),
        }
    }

    /// Whether retained source and enclosing-record selections permit work reuse.
    ///
    /// This is stricter than nominal equality and does not authenticate the
    /// caller's original formal values or effect inputs; their owner must do so.
    /// Missing executable body identity prevents reuse even for the same context.
    pub fn permits_execution_reuse(&self, other: &Self) -> bool {
        fn same_procedure(
            left: &CapturedProcedureIdentity,
            right: &CapturedProcedureIdentity,
        ) -> bool {
            // Source identity alone does not select a body production or its
            // binding environment. Without both, a later use needs its own work.
            left.definition == right.definition
                && left.selected == right.selected
                && left
                    .selected
                    .specialization
                    .as_ref()
                    .is_some_and(|specialization| {
                        specialization.body_bindings.is_some()
                            && specialization.body_version.is_some()
                    })
        }
        if self.own != other.own {
            return false;
        }
        let (left, right) = match (self.source_context(), other.source_context()) {
            (None, None) => return true,
            (Some(left), Some(right)) => (left, right),
            _ => return false,
        };
        left.universe == right.universe
            && left.definition == right.definition
            && left.declaration == right.declaration
            && left.scope == right.scope
            && left.source.same_selection(&right.source)
            && left.selected.same_inputs(&right.selected)
            && left.owners.len() == right.owners.len()
            && left
                .owners
                .iter()
                .zip(&right.owners)
                .all(|(left, right)| match (left, right) {
                    (
                        CapturedAggregateOwner::Module { bindings: left },
                        CapturedAggregateOwner::Module { bindings: right },
                    ) => Arc::ptr_eq(left, right),
                    (
                        CapturedAggregateOwner::Procedure {
                            selected: left,
                            procedure_literals: left_literals,
                        },
                        CapturedAggregateOwner::Procedure {
                            selected: right,
                            procedure_literals: right_literals,
                        },
                    ) => {
                        same_procedure(left, right)
                            && left_literals.len() == right_literals.len()
                            && left_literals.iter().zip(right_literals).all(
                                |((left_key, left), (right_key, right))| {
                                    left_key == right_key && same_procedure(left, right)
                                },
                            )
                    },
                    (
                        CapturedAggregateOwner::Aggregate {
                            definition: left_definition,
                            declaration: left_declaration,
                            context: left,
                        },
                        CapturedAggregateOwner::Aggregate {
                            definition: right_definition,
                            declaration: right_declaration,
                            context: right,
                        },
                    ) => {
                        left_definition == right_definition
                            && left_declaration == right_declaration
                            && left.permits_execution_reuse(right)
                    },
                    (
                        CapturedAggregateOwner::Code {
                            lexical_scope: left_scope,
                            bindings: left,
                        },
                        CapturedAggregateOwner::Code {
                            lexical_scope: right_scope,
                            bindings: right,
                        },
                    ) => left_scope == right_scope && Arc::ptr_eq(left, right),
                    _ => false,
                })
    }

    /// Original record evidence for every enclosing owner. These receipts are
    /// not semantic identity and are never compared by allocation or revision
    /// to decide which instance the context denotes.
    pub fn selected_inputs(&self) -> Vec<&SemanticInputReceipt> {
        fn collect<'a>(
            context: &'a AggregateConstructionContext,
            receipts: &mut Vec<&'a SemanticInputReceipt>,
        ) {
            let Some(source) = context.source_context() else {
                return;
            };
            receipts.push(source.selected_inputs());
            for owner in source.owners() {
                match owner {
                    CapturedAggregateOwner::Module { bindings } => {
                        receipts.push(bindings.selected_input())
                    },
                    CapturedAggregateOwner::Aggregate { context, .. } => collect(context, receipts),
                    CapturedAggregateOwner::Code { bindings, .. } => receipts.extend(
                        bindings
                            .published_type_infos
                            .values()
                            .map(|graph| graph.source_data().receipt()),
                    ),
                    CapturedAggregateOwner::Procedure { .. } => {},
                }
            }
        }
        let mut receipts = Vec::new();
        collect(self, &mut receipts);
        receipts
    }

    /// Semantic equality does not authorize replacing metadata behind an equal
    /// capture. This check supplements original record-receipt admission.
    pub fn compatible_capture_metadata(&self, other: &Self) -> bool {
        match (self.source_context(), other.source_context()) {
            (None, None) => true,
            (Some(left), Some(right)) if left.owners.len() == right.owners.len() => left
                .owners
                .iter()
                .zip(&right.owners)
                .all(|(left, right)| match (left, right) {
                    (
                        CapturedAggregateOwner::Code { bindings: left, .. },
                        CapturedAggregateOwner::Code {
                            bindings: right, ..
                        },
                    ) => {
                        left.compatible_published_inputs(right)
                            && right.compatible_published_inputs(left)
                    },
                    (
                        CapturedAggregateOwner::Aggregate { context: left, .. },
                        CapturedAggregateOwner::Aggregate { context: right, .. },
                    ) => left.compatible_capture_metadata(right),
                    (
                        CapturedAggregateOwner::Module { .. },
                        CapturedAggregateOwner::Module { .. },
                    )
                    | (
                        CapturedAggregateOwner::Procedure { .. },
                        CapturedAggregateOwner::Procedure { .. },
                    ) => true,
                    _ => false,
                }),
            _ => false,
        }
    }
}
