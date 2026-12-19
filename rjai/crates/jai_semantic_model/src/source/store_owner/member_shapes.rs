//! Owner-issued member-shape inputs for checking an unpublished composition.
//!
//! A selection grants immutable construction reads, never canonical publication.
//! Its source record and type inputs remain distinct from the candidate record.

use super::*;

#[cfg(test)]
mod tests;

/// Member input selection whose phase is established by its source owner.
#[derive(Clone, Debug)]
pub struct SelectedMembers<Phase> {
    owner: SemanticStoreOwnerId,
    universe: SemanticUniverseId,
    ty: TypeId,
    definition: Arc<AggregateDef>,
    required: SemanticInputReceipt,
    inputs: Arc<[SemanticInputReceipt]>,
    origin: MemberShapeOrigin,
    phase: Phase,
}

/// All physical member types have been selected; defaults may still be unfinished.
#[derive(Clone, Debug)]
pub struct CheckedMemberTypes {
    /// A direct source writer need not read the namespace it just published.
    issued_namespace: Option<super::PublishedSourceNamespace>,
}

/// Member names are selected, with type requests still owned by the checker.
#[derive(Clone, Debug)]
pub struct MemberTypeInputs(Option<super::PublishedSourceNamespace>);

/// An authenticated type-ready record usable before initializer completion.
pub type SelectedMemberShape = SelectedMembers<CheckedMemberTypes>;

/// Authenticated candidate names whose member types require selected owner inputs.
pub type SelectedMemberNamespace = SelectedMembers<MemberTypeInputs>;

/// A selected namespace member's completed type or checked suppression.
#[derive(Clone, Debug)]
pub struct SelectedMemberType {
    namespace: SelectedMemberNamespace,
    member: crate::AggregateMemberId,
    selected: Option<(TypeId, Arc<Type>)>,
    required: SemanticInputReceipt,
    inputs: Arc<[SemanticInputReceipt]>,
}

/// Proof that a field belongs to the Shape whose final Content is read.
#[derive(Clone, Copy, Debug)]
pub enum ContentFieldProof<'a> {
    /// A field type selected through the Shape's own namespace.
    Selected(&'a SelectedMemberType),
    /// An authored field proven by its source Header. Only a source Shape
    /// issued without a namespace selection accepts this proof; a Shape that
    /// has a namespace must prove the field through it.
    AuthoredSource {
        member: crate::AggregateMemberId,
        ty: TypeId,
    },
}

#[derive(Clone, Debug)]
enum MemberShapeOrigin {
    Source,
    SourceTypes {
        claim_root: Arc<AggregateDef>,
        backing: Arc<AggregateDef>,
        claim: AggregateClaimId,
    },
    Composition {
        source: Arc<SelectedMemberShape>,
        observed: Arc<AggregateDef>,
    },
    Namespace {
        source: Arc<SelectedMemberShape>,
        observed: Arc<AggregateDef>,
        root: Arc<AggregateDef>,
    },
}

/// Private construction of a composition from an issued source shape.
///
/// Members and their checked type inputs are frozen together by `finish`.
pub struct MemberShapeConstruction {
    owner: SemanticStoreOwner,
    source: SelectedMemberShape,
    observed: Arc<AggregateDef>,
    definition: AggregateDef,
}

/// A composition was refused before storage installation or by its adjacent owner.
#[derive(Debug)]
pub enum MemberCompositionPublicationError<E> {
    Input(SemanticInputError),
    Adjacent(E),
}

/// Exact completed payload installed by a successful composition commit.
#[derive(Clone, Debug)]
pub struct CompletedMemberComposition {
    shape: SelectedMemberShape,
    definition: Arc<AggregateDef>,
}

impl CompletedMemberComposition {
    /// Check whether a reflected definition is this completed publication and
    /// the original checking record is its exact lexical predecessor.
    pub fn authenticates_reflection_successor(
        &self,
        original: &Arc<AggregateDef>,
        reflected: &Arc<AggregateDef>,
    ) -> bool {
        Arc::ptr_eq(reflected, self.definition()) && self.retains_lexical_record(original)
    }

    pub fn definition(&self) -> &Arc<AggregateDef> {
        &self.definition
    }

    /// Authenticate the precise checked Shape completed by this payload.
    pub fn completes(&self, shape: &SelectedMemberShape) -> bool {
        self.shape.same_issuance(shape)
    }

    pub(super) fn shape(&self) -> &SelectedMemberShape {
        &self.shape
    }

    /// The exact checked lexical Shape used to issue this composition.
    pub(super) fn retains_lexical_shape(&self, shape: &SelectedMemberShape) -> bool {
        matches!(&self.shape.origin, MemberShapeOrigin::Composition { source, .. }
            if source.same_issuance(shape))
    }

    /// The lexical source Shape was itself the installed predecessor the
    /// writer observed, not a different selection on the same nominal type.
    pub(super) fn retains_observed_lexical_shape(&self, shape: &SelectedMemberShape) -> bool {
        matches!(shape.origin, MemberShapeOrigin::SourceTypes { .. })
            && self.retains_lexical_shape(shape)
            && matches!(&self.shape.origin, MemberShapeOrigin::Composition { observed, .. }
                if Arc::ptr_eq(observed, shape.definition()))
    }

    /// The writer's composed Shape and its exact lexical source Shape.
    pub(super) fn lineage_shapes(&self) -> impl Iterator<Item = &SelectedMemberShape> {
        let source = match &self.shape.origin {
            MemberShapeOrigin::Composition { source, .. } => Some(source.as_ref()),
            _ => None,
        };
        std::iter::once(&self.shape).chain(source)
    }

    /// Whether this exact publication is the lexical Content behind the
    /// composed Shape. An equal record or another successor is not evidence.
    pub(crate) fn retains_lexical_content(
        &self,
        content: &super::source_members::PublishedSourceMembers,
    ) -> bool {
        self.shape.retains_lexical_content(content)
    }

    /// The exact allocations retained as evidence for composing this layout.
    pub(super) fn retains_lexical_record(&self, record: &Arc<AggregateDef>) -> bool {
        let MemberShapeOrigin::Composition { source, observed } = &self.shape.origin else {
            return false;
        };
        Arc::ptr_eq(record, source.definition()) || Arc::ptr_eq(record, observed)
    }
}

/// Actual source-record transitions retained by the existing publication owner.
#[derive(Clone, Debug)]
pub(super) enum SourcePublicationTransition {
    Checked(SourceMemberPublication),
    Composition {
        before: Arc<AggregateDef>,
        definition: Arc<AggregateDef>,
        shape: SelectedMemberShape,
    },
}

impl SelectedMemberShape {
    pub(super) fn from_source_publication(
        owner: &SemanticStoreOwner,
        ty: TypeId,
        definition: Arc<AggregateDef>,
        selected: &SemanticInputReceipt,
    ) -> Result<Self, SemanticInputError> {
        let record = owner
            .records()
            .type_record(ty)
            .ok_or(SemanticInputError::MissingType(ty))?;
        if !matches!(record.as_ref(), Type::Aggregate { definition: id, .. } if *id == definition.id)
            || definition.source.is_none()
        {
            return Err(SemanticInputError::ChangedAggregateIdentity(definition.id));
        }
        let required = shape_inputs(owner, ty, &definition)?;
        Ok(Self {
            owner: owner.owner_id(),
            universe: owner.universe_id(),
            ty,
            definition,
            required,
            inputs: Arc::from([selected.clone()]),
            origin: MemberShapeOrigin::Source,
            phase: CheckedMemberTypes {
                issued_namespace: None,
            },
        })
    }
}

impl<Phase> SelectedMembers<Phase> {
    pub fn owner_id(&self) -> SemanticStoreOwnerId {
        self.owner
    }

    pub fn universe(&self) -> SemanticUniverseId {
        self.universe
    }

    pub fn is_source(&self) -> bool {
        matches!(
            self.origin,
            MemberShapeOrigin::Source | MemberShapeOrigin::SourceTypes { .. }
        )
    }

    pub fn aggregate_type(&self) -> TypeId {
        self.ty
    }

    pub fn definition(&self) -> &Arc<AggregateDef> {
        &self.definition
    }

    /// Original type-check inputs, preserving their individual source images.
    pub fn selected_inputs(&self) -> &[SemanticInputReceipt] {
        &self.inputs
    }

    pub(super) fn required_inputs(&self) -> &SemanticInputReceipt {
        &self.required
    }

    /// The committed lexical Content can coexist with this composed Shape as
    /// provenance, but supplies no authority over its physical layout.
    pub(super) fn retains_lexical_content(
        &self,
        content: &super::source_members::PublishedSourceMembers,
    ) -> bool {
        let MemberShapeOrigin::Composition { source, observed } = &self.origin else {
            return false;
        };
        content.closes_shape(source)
            || Arc::ptr_eq(content.definition(), source.definition())
            || Arc::ptr_eq(content.definition(), observed)
    }

    /// Backing records this issued composition may shadow in a fresh construction.
    /// A default-only publication preserves geometry; its complete record is
    /// still replaced by this exact candidate, not mixed into the selected view.
    pub(super) fn admits_backing(&self, record: &Arc<AggregateDef>) -> bool {
        Arc::ptr_eq(record, &self.definition)
            || self.definition.same_member_shape(record)
            || match &self.origin {
                MemberShapeOrigin::Source => false,
                MemberShapeOrigin::SourceTypes { backing, .. } => {
                    Arc::ptr_eq(record, backing)
                        || !record.source_complete
                            && self.definition.has_same_source_identity(record)
                },
                MemberShapeOrigin::Composition { source, observed }
                | MemberShapeOrigin::Namespace {
                    source, observed, ..
                } => source.admits_backing(record) || Arc::ptr_eq(record, observed),
            }
    }
}

impl SelectedMemberShape {
    pub(super) fn same_selection(&self, other: &Self) -> bool {
        self.owner_id() == other.owner_id() && Arc::ptr_eq(self.definition(), other.definition())
    }

    /// Publishing Content must name the issuing claim, not just its layout.
    /// Abandoning a writer can leave the same allocation available to the next claim.
    pub(super) fn same_issuance(&self, other: &Self) -> bool {
        self.same_selection(other)
            && match (&self.origin, &other.origin) {
                (
                    MemberShapeOrigin::SourceTypes { claim: left, .. },
                    MemberShapeOrigin::SourceTypes { claim: right, .. },
                ) => left == right,
                (MemberShapeOrigin::Source, MemberShapeOrigin::Source)
                | (MemberShapeOrigin::Composition { .. }, MemberShapeOrigin::Composition { .. }) =>
                {
                    // Detached and composed Shapes have no mutable writer claim.
                    // A composition issues its own new definition allocation.
                    true
                },
                _ => false,
            }
    }

    #[cfg(test)]
    pub(super) fn with_test_record(mut self, record: Arc<AggregateDef>) -> Self {
        self.definition = record;
        self
    }

    /// Whether this shape retains the exact namespace selection that issued it.
    pub fn uses_namespace(&self, namespace: &SelectedMemberNamespace) -> bool {
        self.phase.issued_namespace.as_ref().is_some_and(|issued| {
            namespace
                .phase
                .0
                .as_ref()
                .is_some_and(|projected| issued.same_publication(projected))
        }) || self.observed_namespace(namespace)
    }

    pub(super) fn observed_namespace(&self, namespace: &SelectedMemberNamespace) -> bool {
        self.inputs.iter().any(|inputs| {
            matches!(
            inputs.source_members.get(&SourceReadKey::SelectedNamespace(namespace.definition.id)),
            Some(SourceRead::SelectedNamespace(selected)) if selected.same_selection(namespace))
        })
    }

    /// Whether checking this Shape consumed a selected Namespace. Writer provenance
    /// alone is not a read and does not displace authored field Headers.
    pub fn selects_namespace(&self) -> bool {
        self.inputs.iter().any(|inputs| {
            inputs
                .source_members
                .keys()
                .any(|key| matches!(key, SourceReadKey::SelectedNamespace(_)))
        })
    }

    pub(super) fn uses_writer_namespace(&self, writer: &AggregateWriteDraft) -> bool {
        self.inputs.iter().any(|inputs| {
            matches!(inputs.source_members.get(&SourceReadKey::SelectedNamespace(writer.id)),
                Some(SourceRead::SelectedNamespace(namespace)) if namespace.belongs_to_writer(writer))
        })
    }

    /// Retain the issued member selection with its actual helper records.
    /// Ordinary receipt admission authenticates this proof without publishing it.
    pub fn read_receipt(&self) -> SemanticInputReceipt {
        let mut receipt = self.required.clone();
        receipt.source_members.insert(
            SourceReadKey::SelectedShape(self.definition.id),
            SourceRead::SelectedShape(self.clone()),
        );
        receipt
    }
}

impl SemanticInputReceipt {
    /// The Shape actually consumed by this reader, never a later nominal publication.
    pub fn observed_member_shape(&self, id: AggregateId) -> Option<&SelectedMemberShape> {
        match self.source_members.get(&SourceReadKey::SelectedShape(id))? {
            SourceRead::SelectedShape(shape) => Some(shape),
            _ => None,
        }
    }

    /// Whether this reader observed this exact composed member namespace.
    pub fn observes_selected_member_namespace(&self, selected: &SelectedMemberNamespace) -> bool {
        matches!(
            self.source_members.get(&SourceReadKey::SelectedNamespace(selected.definition().id)),
            Some(SourceRead::SelectedNamespace(observed)) if observed.same_selection(selected)
        )
    }

    /// Whether this reader observed this exact member shape, not just its nominal type.
    pub fn observes_selected_member_shape(&self, selected: &SelectedMemberShape) -> bool {
        matches!(
            self.source_members.get(&SourceReadKey::SelectedShape(selected.definition().id)),
            Some(SourceRead::SelectedShape(observed)) if observed.same_issuance(selected)
        )
    }
}

impl SelectedMemberNamespace {
    /// An ordinary source writer, rather than a composed member offer or an
    /// instance, can answer an unfinished field through its declaration Header.
    pub(super) fn selects_ordinary_source_fields(&self) -> bool {
        matches!(&self.origin, MemberShapeOrigin::SourceTypes { .. })
            && self.definition.instance_state().is_none()
            && matches!(
                self.definition.key.kind,
                crate::AggregateKind::Struct | crate::AggregateKind::Union
            )
    }

    /// A replay may omit only the same lexical read with its original closure.
    pub(crate) fn same_read(&self, other: &Self) -> bool {
        self.same_selection(other)
            && self.ty == other.ty
            && Arc::ptr_eq(&self.inputs, &other.inputs)
    }

    /// Authenticate a projection of the exact committed source Namespace,
    /// including the claim that could issue it over an unchanged allocation.
    pub(super) fn issued_by_source_namespace(
        &self,
        owner: SemanticStoreOwnerId,
        claim: AggregateClaimId,
        record: &Arc<AggregateDef>,
    ) -> bool {
        self.owner == owner
            && Arc::ptr_eq(&self.definition, record)
            && matches!(&self.origin,
                MemberShapeOrigin::SourceTypes { claim: issued, .. } if *issued == claim)
    }

    pub(super) fn with_publication(mut self, publication: super::PublishedSourceNamespace) -> Self {
        self.phase = MemberTypeInputs(Some(publication));
        self
    }

    pub(super) fn belongs_to_writer(&self, writer: &AggregateWriteDraft) -> bool {
        self.owner == writer.owner.owner_id()
            && self.definition.id == writer.id
            && matches!(&self.origin,
                MemberShapeOrigin::SourceTypes { claim, .. } if *claim == writer.claim)
    }

    /// The lexical selection is evidence of this composition, not another
    /// namespace to install in a consumer of the composition.
    pub(super) fn retains_lexical_namespace(&self, lexical: &Self) -> bool {
        matches!(&self.origin, MemberShapeOrigin::Namespace { source, .. }
            if source.definition.id == lexical.definition.id && source.uses_namespace(lexical))
    }

    pub(super) fn retains_lexical_member_type(&self, member: &SelectedMemberType) -> bool {
        self.retains_lexical_namespace(member.namespace())
            && matches!(&self.origin, MemberShapeOrigin::Namespace { source, .. }
            if source.selected_inputs().iter().any(|input| matches!(
                input.source_members.get(&SourceReadKey::SelectedMemberType(
                    self.definition.id, Some(member.member()),
                )),
                Some(SourceRead::SelectedMemberType(selected)) if selected.same_selection(member)
            )))
    }

    /// Observe these candidate names without claiming type/default completion.
    pub fn read_receipt(&self) -> SemanticInputReceipt {
        let mut receipt = self.required.clone();
        receipt.source_members.insert(
            SourceReadKey::SelectedNamespace(self.definition.id),
            SourceRead::SelectedNamespace(self.clone()),
        );
        receipt
    }

    pub(super) fn same_selection(&self, other: &Self) -> bool {
        match (&self.origin, &other.origin) {
            (
                MemberShapeOrigin::Namespace { root: left, .. },
                MemberShapeOrigin::Namespace { root: right, .. },
            ) => self.owner == other.owner && Arc::ptr_eq(left, right),
            (
                MemberShapeOrigin::SourceTypes {
                    backing: left,
                    claim: left_claim,
                    ..
                },
                MemberShapeOrigin::SourceTypes {
                    backing: right,
                    claim: right_claim,
                    ..
                },
            ) => {
                self.owner == other.owner
                    && left_claim == right_claim
                    && Arc::ptr_eq(left, right)
                    && Arc::ptr_eq(&self.definition, &other.definition)
            },
            _ => false,
        }
    }
}

impl SelectedMemberType {
    pub fn namespace(&self) -> &SelectedMemberNamespace {
        &self.namespace
    }
    pub fn member(&self) -> crate::AggregateMemberId {
        self.member
    }
    pub fn ty(&self) -> Option<TypeId> {
        self.selected.as_ref().map(|(ty, _)| *ty)
    }
    pub(super) fn required_inputs(&self) -> &SemanticInputReceipt {
        &self.required
    }
    pub(super) fn selected_inputs(&self) -> &[SemanticInputReceipt] {
        &self.inputs
    }
    pub(super) fn same_selection(&self, other: &Self) -> bool {
        self.namespace.same_selection(&other.namespace)
            && self.member == other.member
            && self.inputs.len() == other.inputs.len()
            && self
                .inputs
                .iter()
                .zip(other.inputs.iter())
                .all(|(left, right)| left.same_inputs(right))
            && match (&self.selected, &other.selected) {
                (None, None) => true,
                (Some((left, left_record)), Some((right, right_record))) => {
                    left == right && Arc::ptr_eq(left_record, right_record)
                },
                _ => false,
            }
    }
    /// Refine a view without changing any previously completed member result.
    pub(super) fn apply_to(
        &self,
        current: &Arc<AggregateDef>,
    ) -> Result<Arc<AggregateDef>, SemanticInputError> {
        let id = self.namespace.definition.id;
        let fields = current
            .template_fields()
            .map_err(|_| SemanticInputError::ChangedAggregate(id))?;
        let existing = fields.get_by_identity(self.member);
        match (existing.map(|field| field.payload.ty), self.ty()) {
            (None, None) => return Ok(Arc::clone(current)),
            (Some(crate::FieldTypeSpec::Known(previous)), Some(ty)) if previous == ty => {
                return Ok(Arc::clone(current));
            },
            (
                Some(
                    crate::FieldTypeSpec::AwaitingOwner | crate::FieldTypeSpec::InferFromDefault(_),
                ),
                _,
            ) => {},
            _ => return Err(SemanticInputError::ChangedAggregate(id)),
        }
        let mut builder = crate::MemberProductBuilder::new();
        for field in fields.iter() {
            let mut field = field.clone();
            if field.identity == self.member {
                let Some(ty) = self.ty() else {
                    continue;
                };
                field.payload.ty = crate::FieldTypeSpec::Known(ty);
            }
            builder
                .push(field)
                .map_err(|_| SemanticInputError::ChangedAggregate(id))?;
        }
        let mut next = current.as_ref().clone();
        next.set_template_fields(builder.finish());
        Ok(Arc::new(next))
    }
    /// Retain the completed type under the original namespace selection.
    pub fn read_receipt(&self) -> SemanticInputReceipt {
        let mut receipt = self.namespace.read_receipt();
        // Both inputs originate at the same immutable owner and canonical type table.
        receipt
            .merge_selected(&self.required)
            .expect("selected member type retains its namespace's canonical inputs");
        receipt.source_members.insert(
            SourceReadKey::SelectedMemberType(self.namespace.definition.id, Some(self.member)),
            SourceRead::SelectedMemberType(self.clone()),
        );
        receipt
    }
}

impl SemanticStoreOwner {
    /// Publish completed defaults for this exact issued composition.
    ///
    /// The adjacent owner publishes its prepared facet before installation;
    /// refusal leaves the canonical record allocation and revision unchanged.
    /// After installation, `committed` publishes infallible environment/wake
    /// changes under the same lock. Neither callback may read this store.
    pub fn publish_composed_members<T, E>(
        &self,
        shape: &SelectedMemberShape,
        definition: Arc<AggregateDef>,
        adjacent: impl FnOnce() -> Result<T, E>,
        committed: impl FnOnce(CompletedMemberComposition, &T),
    ) -> Result<T, MemberCompositionPublicationError<E>> {
        use MemberCompositionPublicationError::Input;
        if shape.owner != self.owner_id() {
            return Err(Input(SemanticInputError::DifferentOwner));
        }
        let id = shape.definition.id;
        if !matches!(shape.origin, MemberShapeOrigin::Composition { .. })
            || !definition.source_complete
            || !shape.definition.same_member_shape(&definition)
            || definition
                .field_records()
                .map_err(|error| {
                    Input(SemanticInputError::MemberProductUnavailable {
                        aggregate: id,
                        error,
                    })
                })?
                .iter()
                .any(|field| field.initialization_pending())
        {
            return Err(Input(SemanticInputError::ChangedAggregate(id)));
        }
        let mut state = self
            .state
            .stores
            .lock()
            .map_err(|_| Input(SemanticInputError::Poisoned))?;
        SourceRead::SelectedShape(shape.clone())
            .authenticate_live(&state, self.owner_id())
            .map_err(Input)?;
        let current = state
            .stores
            .aggregates
            .get(id)
            .ok_or(Input(SemanticInputError::MissingAggregate(id)))?;
        if !shape.admits_backing(current)
            || state.aggregate_claims.get(&id).is_some_and(Option::is_some)
        {
            return Err(Input(SemanticInputError::ChangedAggregate(id)));
        }
        // Reusing storage is an idempotent publication only for the exact
        // installed Shape. The adjacent owner must allocate a new payload for
        // a distinct selection, even if its fields compare equal.
        if Arc::ptr_eq(current, &definition) {
            let proof = state
                .stores
                .aggregates
                .installed_composition(id)
                .filter(|proof| proof.completes(shape))
                .cloned()
                .ok_or(Input(SemanticInputError::ChangedAggregate(id)))?;
            let published = adjacent().map_err(MemberCompositionPublicationError::Adjacent)?;
            committed(proof, &published);
            return Ok(published);
        }
        super::publication::validate_live_metadata(&definition, &state.stores).map_err(Input)?;
        let published = adjacent().map_err(MemberCompositionPublicationError::Adjacent)?;
        let proof = CompletedMemberComposition {
            shape: shape.clone(),
            definition: Arc::clone(&definition),
        };
        let retired = {
            let installed = Arc::clone(&definition);
            let retired = state
                .stores
                .aggregates
                .install_composed_members(proof.clone());
            state.source_publications.entry(id).or_default().push(
                SourcePublicationTransition::Composition {
                    before: Arc::clone(&retired),
                    definition: installed,
                    shape: shape.clone(),
                },
            );
            state.revision = jai_base::next_revision();
            retired
        };
        committed(proof, &published);
        drop(state);
        drop(retired);
        Ok(published)
    }

    /// Complete one exact candidate namespace from all of its selected type results.
    /// Original checker receipts are retained alongside the member completions.
    pub fn complete_member_namespace<'inputs>(
        &self,
        namespace: &SelectedMemberNamespace,
        members: &[SelectedMemberType],
        selected: impl IntoIterator<Item = &'inputs SemanticInputReceipt>,
    ) -> Result<SelectedMemberShape, SemanticInputError> {
        if namespace.owner != self.owner_id() {
            return Err(SemanticInputError::DifferentOwner);
        }
        let origin = match &namespace.origin {
            MemberShapeOrigin::Namespace {
                source, observed, ..
            } => MemberShapeOrigin::Composition {
                source: Arc::clone(source),
                observed: Arc::clone(observed),
            },
            MemberShapeOrigin::SourceTypes {
                claim_root,
                backing,
                claim,
            } => MemberShapeOrigin::SourceTypes {
                claim_root: Arc::clone(claim_root),
                backing: Arc::clone(backing),
                claim: *claim,
            },
            _ => {
                return Err(SemanticInputError::ChangedAggregate(
                    namespace.definition.id,
                ));
            },
        };
        let mut definition = Arc::clone(namespace.definition());
        for member in members {
            if !member.namespace.same_selection(namespace) {
                return Err(SemanticInputError::ChangedAggregate(
                    namespace.definition.id,
                ));
            }
            definition = member.apply_to(&definition)?;
        }
        let required = shape_inputs(self, namespace.ty, &definition)?;
        let selected = selected.into_iter().cloned().collect::<Vec<_>>();
        if selected.iter().any(|input| input.owner != self.owner_id()) {
            return Err(SemanticInputError::DifferentOwner);
        }
        // A composed namespace already owns the lexical inputs. Replay them
        // through that issuer, not directly beside the composed namespace in
        // the completed shape, where they would select the lexical phase again.
        let inherited = match &namespace.origin {
            MemberShapeOrigin::Namespace { .. } => &[][..],
            _ => namespace.inputs.as_ref(),
        };
        let inputs = inherited
            .iter()
            .cloned()
            .chain(std::iter::once(namespace.read_receipt()))
            .chain(members.iter().map(SelectedMemberType::read_receipt))
            .chain(selected)
            .collect();
        Ok(SelectedMemberShape {
            owner: namespace.owner,
            universe: namespace.universe,
            ty: namespace.ty,
            definition,
            required,
            inputs,
            origin,
            phase: CheckedMemberTypes {
                issued_namespace: None,
            },
        })
    }

    /// Bind a completed owner result to one actual pending namespace member.
    /// `None` means checked suppression, never an unfinished type.
    /// Original checker receipts accompany the result through partial admission.
    pub fn select_member_type<'inputs>(
        &self,
        namespace: &SelectedMemberNamespace,
        member: crate::AggregateMemberId,
        ty: Option<TypeId>,
        selected: impl IntoIterator<Item = &'inputs SemanticInputReceipt>,
    ) -> Result<SelectedMemberType, SemanticInputError> {
        if namespace.owner != self.owner_id() {
            return Err(SemanticInputError::DifferentOwner);
        }
        let member_record = namespace
            .definition
            .template_fields()
            .ok()
            .and_then(|members| members.get_by_identity(member))
            .ok_or(SemanticInputError::ChangedAggregate(
                namespace.definition.id,
            ))?;
        if !matches!(
            (member_record.payload.ty, ty),
            (
                crate::FieldTypeSpec::AwaitingOwner | crate::FieldTypeSpec::InferFromDefault(_),
                _
            ) | (crate::FieldTypeSpec::Known(_), Some(_))
        ) || matches!(
            (member_record.payload.ty, ty),
            (crate::FieldTypeSpec::Known(previous), Some(selected)) if previous != selected
        ) {
            return Err(SemanticInputError::ChangedAggregate(
                namespace.definition.id,
            ));
        }
        let inputs = selected.into_iter().cloned().collect::<Vec<_>>();
        if inputs.iter().any(|input| input.owner != self.owner_id()) {
            return Err(SemanticInputError::DifferentOwner);
        }
        let required = self.records().selected_values(ty, [])?;
        let selected = ty
            .map(|ty| {
                self.records()
                    .type_record(ty)
                    .map(|record| (ty, record))
                    .ok_or(SemanticInputError::MissingType(ty))
            })
            .transpose()?;
        if let Some((ty, record)) = &selected
            && !inputs.iter().flat_map(|input| input.types.iter()).any(
                |(selected_ty, selected_record)| {
                    selected_ty == ty && Arc::ptr_eq(record, selected_record)
                },
            )
        {
            return Err(SemanticInputError::MissingType(*ty));
        }
        Ok(SelectedMemberType {
            namespace: namespace.clone(),
            member,
            selected,
            required,
            inputs: inputs.into(),
        })
    }

    /// Begin an immutable candidate under an actual source shape and current base.
    /// This takes no aggregate writer and does not change the canonical record.
    pub fn compose_member_shape(
        &self,
        source: &SelectedMemberShape,
    ) -> Result<MemberShapeConstruction, SemanticInputError> {
        if source.owner != self.owner_id() {
            return Err(SemanticInputError::DifferentOwner);
        }
        if !source.is_source() {
            return Err(SemanticInputError::ChangedAggregateIdentity(
                source.definition.id,
            ));
        }
        let observed = self
            .records()
            .aggregate_record(source.definition.id)
            .ok_or(SemanticInputError::MissingAggregate(source.definition.id))?;
        if observed.key != source.definition.key || observed.source != source.definition.source {
            return Err(SemanticInputError::ChangedAggregateIdentity(
                source.definition.id,
            ));
        }
        Ok(MemberShapeConstruction {
            owner: self.clone(),
            source: source.clone(),
            observed,
            definition: source.definition.as_ref().clone(),
        })
    }
}

impl AggregateWriteDraft {
    /// Prepare an enum's checked Shape from this writer's actual namespace and
    /// completed integer product, without changing canonical source Content.
    ///
    /// The caller retains the returned shape through adjacent publication
    /// refusal. The writer is unchanged until that publication accepts it.
    pub fn selected_enum_member_shape(
        &self,
        namespace: &SelectedMemberNamespace,
        members: &crate::EnumMemberPublication,
        selected: &SemanticInputReceipt,
    ) -> Result<SelectedMemberShape, SemanticInputError> {
        if !self.owns_member_namespace(namespace)
            || selected.owner_id() != self.owner.owner_id()
            || !matches!(
                self.definition().key.kind,
                crate::AggregateKind::Enum | crate::AggregateKind::EnumFlags
            )
        {
            return Err(SemanticInputError::ChangedAggregateIdentity(self.id));
        }
        let complete =
            members
                .completed()
                .map_err(|error| SemanticInputError::MemberProductUnavailable {
                    aggregate: self.id,
                    error,
                })?;
        for member in complete.members() {
            if Some(member.identity.source) != self.definition().source {
                return Err(SemanticInputError::ChangedAggregateIdentity(self.id));
            }
            let retained = selected
                .constants
                .binary_search_by_key(&member.payload.value, |(id, _)| *id)
                .ok()
                .map(|index| selected.constants[index].1.as_ref());
            if !matches!(retained, Some(ConstantValue::Integer(_))) {
                return Err(SemanticInputError::MissingConstant(member.payload.value));
            }
        }
        let mut definition = self.definition().clone();
        definition.enum_members = members.clone();
        definition.source_complete = false;
        let required = shape_inputs(&self.owner, namespace.ty, &definition)?;
        let inputs = namespace
            .inputs
            .iter()
            .cloned()
            .chain(std::iter::once(namespace.read_receipt()))
            .chain(std::iter::once(selected.clone()))
            .collect();
        Ok(SelectedMemberShape {
            owner: namespace.owner,
            universe: namespace.universe,
            ty: namespace.ty,
            definition: Arc::new(definition),
            required,
            inputs,
            origin: namespace.origin.clone(),
            phase: CheckedMemberTypes {
                issued_namespace: None,
            },
        })
    }

    /// Whether this live source writer issued the unchanged candidate.
    pub fn owns_member_namespace(&self, selected: &SelectedMemberNamespace) -> bool {
        self.active
            && selected.belongs_to_writer(self)
            && selected.definition.as_ref() == self.definition()
            && matches!(&selected.origin,
                MemberShapeOrigin::SourceTypes { backing, claim, .. }
                    if *claim == self.claim && Arc::ptr_eq(backing, &self.base))
    }

    /// Select the source writer's actual names before all member types complete.
    /// The writer and original selected receipts authenticate the candidate.
    /// Enum names likewise precede their ordered value production; this does
    /// not grant the checked Shape or completed Content facets.
    pub fn selected_member_namespace(
        &self,
        ty: TypeId,
        selected: &SemanticInputReceipt,
    ) -> Result<SelectedMemberNamespace, SemanticInputError> {
        self.select_member_namespace_record(ty, selected, self.shared_definition())
    }

    pub(super) fn select_member_namespace_record(
        &self,
        ty: TypeId,
        selected: &SemanticInputReceipt,
        definition: Arc<AggregateDef>,
    ) -> Result<SelectedMemberNamespace, SemanticInputError> {
        if definition.id != self.id
            || definition.key != self.base.key
            || definition.source.is_none()
            || (definition.instance_state().is_some()
                && !definition.is_unapplied_constructor()
                && !self.is_concrete_member_writer())
        {
            return Err(SemanticInputError::ChangedAggregateIdentity(self.id));
        }
        let input_type = self
            .owner
            .records()
            .type_record(ty)
            .ok_or(SemanticInputError::MissingType(ty))?;
        if !matches!(input_type.as_ref(), Type::Aggregate { definition, .. } if *definition == self.id)
        {
            return Err(SemanticInputError::ChangedType(ty));
        }
        if selected.owner_id() != self.owner.owner_id() {
            return Err(SemanticInputError::DifferentOwner);
        }
        Ok(SelectedMemberNamespace {
            owner: self.owner.owner_id(),
            universe: self.owner.universe_id(),
            ty,
            required: member_inputs(&self.owner, ty, &definition, MemberTypePhase::Inputs)?,
            definition,
            inputs: Arc::from([selected.clone()]),
            origin: MemberShapeOrigin::SourceTypes {
                claim_root: Arc::clone(&self.claim_root),
                backing: Arc::clone(&self.base),
                claim: self.claim,
            },
            phase: MemberTypeInputs(None),
        })
    }

    /// Select this source writer's checked member types without completing defaults.
    ///
    /// Identity and backing come from the live writer; callers cannot supply an
    /// aggregate record. Every physical field type must already be known.
    pub fn selected_member_shape(
        &self,
        ty: TypeId,
        selected: &SemanticInputReceipt,
    ) -> Result<SelectedMemberShape, SemanticInputError> {
        let definition = self.definition();
        if definition.id != self.id
            || definition.key != self.base.key
            || definition.source.is_none()
            || (definition.instance_state().is_some()
                && !definition.is_unapplied_constructor()
                && !self.is_concrete_member_writer())
        {
            return Err(SemanticInputError::ChangedAggregateIdentity(self.id));
        }
        let input_type = self
            .owner
            .records()
            .type_record(ty)
            .ok_or(SemanticInputError::MissingType(ty))?;
        if !matches!(input_type.as_ref(), Type::Aggregate { definition, .. } if *definition == self.id)
        {
            return Err(SemanticInputError::ChangedType(ty));
        }
        if selected.owner_id() != self.owner.owner_id() {
            return Err(SemanticInputError::DifferentOwner);
        }
        let required = shape_inputs(&self.owner, ty, definition)?;
        let definition = self.shared_definition();
        let issued_namespace = self
            .issued_namespace
            .as_ref()
            .filter(|publication| publication.preserves_shape_members(&definition, &self.owner))
            .cloned();
        Ok(SelectedMemberShape {
            owner: self.owner.owner_id(),
            universe: self.owner.universe_id(),
            ty,
            definition,
            required,
            inputs: Arc::from([selected.clone()]),
            origin: MemberShapeOrigin::SourceTypes {
                claim_root: Arc::clone(&self.claim_root),
                backing: Arc::clone(&self.base),
                claim: self.claim,
            },
            phase: CheckedMemberTypes { issued_namespace },
        })
    }

    /// Issue the Shape that the ordinary source member writer will close into Content.
    /// No caller can attach a different Shape when requesting publication.
    pub fn seal_source_member_shape(
        &mut self,
        ty: TypeId,
        selected: &SemanticInputReceipt,
    ) -> Result<SelectedMemberShape, SemanticInputError> {
        if let Some(shape) = &self.checked_member_shape {
            if shape.aggregate_type() == ty
                && shape.definition().as_ref() == self.definition()
                && shape.selected_inputs()[0].same_inputs(selected)
            {
                return Ok(shape.clone());
            }
            return Err(SemanticInputError::ChangedAggregate(self.id));
        }
        let shape = self.selected_member_shape(ty, selected)?;
        self.checked_member_shape = Some(shape.clone());
        Ok(shape)
    }
}

impl MemberShapeConstruction {
    /// Replace only the member payload; identity remains fixed by the source issuer.
    pub fn set_template_fields(&mut self, members: crate::CompletedMembers<crate::FieldSpec>) {
        self.definition.set_template_fields(members);
    }

    pub fn set_context_extent(&mut self, extent: Option<crate::ContextExtent>) {
        self.definition.context_extent = extent;
    }

    /// Seal candidate names while their selected owner still owes field types.
    /// Source fields retain their checked types; new slots remain `AwaitingOwner`.
    pub fn finish_namespace(mut self) -> Result<SelectedMemberNamespace, SemanticInputError> {
        if !matches!(
            self.definition.key.kind,
            crate::AggregateKind::Struct | crate::AggregateKind::Union
        ) {
            return Err(SemanticInputError::ChangedAggregate(self.definition.id));
        }
        self.definition.source_complete = false;
        let required = member_inputs(
            &self.owner,
            self.source.ty,
            &self.definition,
            MemberTypePhase::Inputs,
        )?;
        let inputs = self
            .source
            .inputs
            .iter()
            .cloned()
            .chain(std::iter::once(self.source.required.clone()))
            .collect();
        let definition = Arc::new(self.definition);
        Ok(SelectedMemberNamespace {
            owner: self.owner.owner_id(),
            universe: self.owner.universe_id(),
            ty: self.source.ty,
            definition: Arc::clone(&definition),
            required,
            inputs,
            origin: MemberShapeOrigin::Namespace {
                source: Arc::new(self.source),
                observed: self.observed,
                root: definition,
            },
            phase: MemberTypeInputs(None),
        })
    }

    /// Seal the candidate with the exact records selected by its type checks.
    /// Every field type must be known; unfinished defaults remain `AwaitingOwner`.
    pub fn finish<'selected>(
        mut self,
        selected: impl IntoIterator<Item = &'selected SemanticInputReceipt>,
    ) -> Result<SelectedMemberShape, SemanticInputError> {
        let selected = selected.into_iter().collect::<Vec<_>>();
        if selected
            .iter()
            .any(|selected| selected.owner != self.owner.owner_id())
        {
            return Err(SemanticInputError::DifferentOwner);
        }
        let id = self.definition.id;
        let fields = self.definition.field_records().map_err(|error| {
            SemanticInputError::MemberProductUnavailable {
                aggregate: id,
                error,
            }
        })?;
        for field in fields.iter() {
            let ty = field.ty().ok_or(SemanticInputError::ChangedAggregate(id))?;
            let expected = selected
                .iter()
                .flat_map(|selected| selected.types.iter())
                .find(|(candidate, _)| *candidate == ty)
                .map(|(_, record)| record)
                .or_else(|| {
                    self.source
                        .required
                        .types
                        .iter()
                        .find(|(candidate, _)| *candidate == ty)
                        .map(|(_, record)| record)
                })
                .ok_or(SemanticInputError::MissingType(ty))?;
            if !self
                .owner
                .records()
                .type_record(ty)
                .is_some_and(|record| Arc::ptr_eq(&record, expected))
            {
                return Err(SemanticInputError::ChangedType(ty));
            }
        }
        // Geometry admission is independent of initializer completion, including
        // when its source record happened to have completed its own defaults.
        self.definition.source_complete = false;
        let required = shape_inputs(&self.owner, self.source.ty, &self.definition)?;
        let inputs = self
            .source
            .inputs
            .iter()
            .cloned()
            .chain(std::iter::once(self.source.required.clone()))
            .chain(selected.into_iter().cloned())
            .collect();
        Ok(SelectedMemberShape {
            owner: self.owner.owner_id(),
            universe: self.owner.universe_id(),
            ty: self.source.ty,
            definition: Arc::new(self.definition),
            required,
            inputs,
            origin: MemberShapeOrigin::Composition {
                source: Arc::new(self.source),
                observed: self.observed,
            },
            phase: CheckedMemberTypes {
                issued_namespace: None,
            },
        })
    }
}

impl SemanticConstruction<'_> {
    fn admit_composed_shape_inputs(
        &self,
        predecessor: &CompletedMemberComposition,
        shape: &SelectedMemberShape,
    ) -> Result<(), SemanticInputError> {
        if shape.owner_id() != self.owner || predecessor.shape().owner_id() != self.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        let id = shape.definition().id;
        if predecessor.shape().universe() != shape.universe()
            || predecessor.shape().aggregate_type() != shape.aggregate_type()
            || !matches!(&shape.origin, MemberShapeOrigin::Composition { .. })
            || !shape
                .definition()
                .has_same_source_identity(predecessor.definition())
        {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        self.admit_selected_values(&shape.required_inputs().selected_values_only())?;
        Ok(())
    }

    /// Measure a candidate before publishing it. The root comes from the authenticated
    /// replacement, while by-value children retain the construction's selected records.
    pub fn composed_layout(
        &self,
        records: &SemanticRecords<'_>,
        predecessor: &CompletedMemberComposition,
        shape: &SelectedMemberShape,
        target: &crate::TargetSpec,
    ) -> Result<Result<crate::Layout, crate::LayoutError>, SemanticInputError> {
        self.source_admission_backing(records)?;
        self.admit_composed_shape_inputs(predecessor, shape)?;
        let input = crate::SourceBodyRecords {
            records,
            definition: Arc::clone(shape.definition()),
            resolved_member_types: Default::default(),
        };
        let mut layouts = crate::LayoutStore::new();
        Ok(layouts
            .layout_of_source_body(&input, shape.aggregate_type(), target)
            .map(|id| layouts.get(id).expect("candidate layout").clone()))
    }

    /// Select a published composition in a construction that already selected
    /// its exact Shape. An independent whole-record pin is never replaced.
    pub fn admit_completed_composition(
        &self,
        completed: &CompletedMemberComposition,
    ) -> Result<(), SemanticInputError> {
        let SemanticConstructionBacking::Image { member_facets, .. } = &self.backing else {
            return Err(SemanticInputError::NotImageConstruction);
        };
        if completed.shape().owner_id() != self.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        let id = completed.definition().id;
        let pins = super::source_members::try_borrow_records(&self.aggregates)?;
        let mut facets = super::source_members::try_borrow_records(member_facets)?;
        if !facets
            .selected_shape(id)
            .is_some_and(|shape| completed.completes(shape))
            || facets.completed_composition(id).is_some_and(|previous| {
                !Arc::ptr_eq(previous.definition(), completed.definition())
                    || !previous.completes(completed.shape())
            })
            || pins
                .get(&id)
                .is_some_and(|record| !Arc::ptr_eq(record, completed.definition()))
        {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        facets.insert_completed_composition(completed.clone());
        Ok(())
    }

    /// Admit issued candidate names before any aggregate-content selection.
    pub fn admit_selected_member_namespace(
        &self,
        namespace: &SelectedMemberNamespace,
    ) -> Result<SemanticInputReceipt, SemanticInputError> {
        self.admit_selected_values(&namespace.read_receipt())
    }

    /// Join one completed type/suppression without replacing prior selected results.
    pub fn admit_selected_member_type(
        &self,
        selected: &SelectedMemberType,
    ) -> Result<SemanticInputReceipt, SemanticInputError> {
        self.admit_selected_values(&selected.read_receipt())
    }

    /// Admit an issued shape before any member of that aggregate is selected.
    /// An older selected aggregate cannot be silently replaced by a candidate.
    /// Published-member admission remains a separate, stricter operation.
    pub fn admit_selected_member_shape(
        &self,
        shape: &SelectedMemberShape,
    ) -> Result<SemanticInputReceipt, SemanticInputError> {
        if shape.owner != self.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        let SemanticConstructionBacking::Image {
            source,
            member_facets,
            ..
        } = &self.backing
        else {
            return Err(SemanticInputError::NotImageConstruction);
        };
        let id = shape.definition.id;
        if self
            .aggregates
            .lock()
            .expect("semantic record pins were poisoned")
            .get(&id)
            .is_some_and(|record| !Arc::ptr_eq(record, &shape.definition))
        {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        {
            let facets = member_facets
                .lock()
                .expect("construction member facets were poisoned");
            if (source
                .aggregates()
                .get(id)
                .is_some_and(|record| !shape.admits_backing(record)))
                || facets
                    .selected_shape(id)
                    .is_some_and(|previous| !previous.same_issuance(shape))
            {
                return Err(SemanticInputError::ChangedAggregate(id));
            }
        }
        let original = shape.read_receipt();
        let admission = self.prepare_selected_values(&original)?;
        let receipt = admission.commit();
        let mut facets = member_facets
            .lock()
            .expect("construction member facets were poisoned");
        if facets
            .selected_shape(id)
            .is_some_and(|previous| !previous.same_issuance(shape))
        {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        facets.insert_selected_shape(shape.clone());
        Ok(receipt)
    }
}

pub(super) fn declared_enum_backing(record: &AggregateDef) -> Option<TypeId> {
    matches!(
        record.key.kind,
        crate::AggregateKind::Enum | crate::AggregateKind::EnumFlags
    )
    .then_some(record.underlying)
    .flatten()
}

impl SemanticRecords<'_> {
    /// Read an enum's backing from an already-admitted checked namespace.
    ///
    /// This retains that exact namespace/header input without requiring enum
    /// values, checked Shape, Content or descriptor bytes. A bare nominal ID
    /// with no such admitted selection receives no backing answer here.
    pub fn selected_enum_backing_type(&self, ty: TypeId) -> Option<TypeId> {
        self.read_enum_backing_type(ty, true)
    }

    /// Select only the declared enum representation, like an already-placed
    /// enum's layout receipt. The source identity and backing type are inputs;
    /// the incomplete enum shell and member values are not.
    pub fn enum_backing_type(&self, ty: TypeId) -> Option<TypeId> {
        self.read_enum_backing_type(ty, false)
    }

    fn read_enum_backing_type(&self, ty: TypeId, require_namespace: bool) -> Option<TypeId> {
        let record = self.type_record(ty)?;
        let Type::Aggregate { definition: id, .. } = record.as_ref() else {
            return None;
        };
        let id = *id;
        let declared = if require_namespace {
            None
        } else {
            self.aggregate_identity(id).and_then(|(key, source)| {
                let header = self.nominal_aggregate_record(id)?;
                if header.key != key || header.source != source {
                    return None;
                }
                declared_enum_backing(&header)
            })
        };
        let namespace = match &self.backing {
            SemanticRecordsBacking::ConstructionImage { member_facets, .. } => {
                source_members::try_borrow_records(member_facets)
                    .ok()?
                    .selected_namespace(id)
                    .cloned()
            },
            _ => None,
        }
        .or_else(|| {
            let pins = self
                .aggregates
                .lock()
                .expect("semantic record pins were poisoned");
            match pins.source.get(&SourceReadKey::SelectedNamespace(id)) {
                Some(SourceRead::SelectedNamespace(namespace)) => Some(namespace.clone()),
                _ => None,
            }
        });
        let backing = if let Some(namespace) = namespace {
            if namespace.owner_id() != self.owner || namespace.aggregate_type() != ty {
                return None;
            }
            let backing = declared_enum_backing(namespace.definition())?;
            // The scalar reader does not consume lexical member selection when
            // the authenticated declaration already supplies this same backing.
            if declared != Some(backing) {
                self.record_source_read(
                    SourceReadKey::SelectedNamespace(id),
                    SourceRead::SelectedNamespace(namespace),
                )
                .ok()?;
            }
            backing
        } else {
            declared?
        };
        self.type_record(backing)?;
        Some(backing)
    }
}

fn shape_inputs(
    owner: &SemanticStoreOwner,
    ty: TypeId,
    definition: &AggregateDef,
) -> Result<SemanticInputReceipt, SemanticInputError> {
    member_inputs(owner, ty, definition, MemberTypePhase::Checked)
}

#[derive(Clone, Copy)]
enum MemberTypePhase {
    Inputs,
    Checked,
}

fn member_inputs(
    owner: &SemanticStoreOwner,
    ty: TypeId,
    definition: &AggregateDef,
    phase: MemberTypePhase,
) -> Result<SemanticInputReceipt, SemanticInputError> {
    let mut types = vec![ty];
    let mut constants = Vec::new();
    if matches!(
        definition.key.kind,
        crate::AggregateKind::Enum | crate::AggregateKind::EnumFlags
    ) {
        match definition.enum_members.completed() {
            Ok(members) => {
                constants.extend(members.members().iter().map(|member| member.payload.value));
            },
            // Names are an input to the ordered initializer producer. A genuine
            // unapplied constructor can also complete descriptive Shape without
            // supplying integer values for its still-unbound own parameters.
            // Neither case certifies concrete enum Content or value readiness.
            Err(crate::MemberProductUnavailable::Pending)
                if matches!(phase, MemberTypePhase::Inputs)
                    || definition.is_unapplied_constructor() => {},
            Err(error) => {
                return Err(SemanticInputError::MemberProductUnavailable {
                    aggregate: definition.id,
                    error,
                });
            },
        }
        types.extend(definition.underlying);
    }
    let fields = definition.physical_field_records().map_err(|error| {
        SemanticInputError::MemberProductUnavailable {
            aggregate: definition.id,
            error,
        }
    })?;
    for field in fields.into_iter().flat_map(|fields| fields.iter()) {
        match field.ty() {
            Some(ty) => types.push(ty),
            None if matches!(phase, MemberTypePhase::Inputs)
                && matches!(
                    field,
                    crate::FieldMemberRef::Template(field)
                        if matches!(
                            field.payload.ty,
                            crate::FieldTypeSpec::AwaitingOwner
                                | crate::FieldTypeSpec::InferFromDefault(_)
                        )
                ) => {},
            None => return Err(SemanticInputError::ChangedAggregate(definition.id)),
        }
        constants.extend(field.union_tag());
    }
    owner.records().selected_values(types, constants)
}
