//! The aggregate definition store: allocation, keyed and source-identity lookup, rollback and invariant verification.

use std::collections::BTreeMap;

use super::{
    AggregateArgument, AggregateDef, AggregateId, AggregateInstanceKey, AggregateInstanceState,
    AggregateKey, AggregateSourceId, TypeInfoPolicy,
};
use crate::{ConstantInterner, Type, TypeId, TypeInterner};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AggregateStoreCounters {
    pub requests: u64,
    pub builds: u64,
    pub reuses: u64,
    pub shells: u64,
    pub finalizations: u64,
    pub failed: u64,
    pub rejected_mutations: u64,
}

#[derive(Clone, Debug, Default)]
pub struct AggregateStore {
    /// Shared so a reader (or a sealed snapshot of the whole store) holds a
    /// definition without copying its members; incomplete definitions copy on write.
    pub(super) definitions: crate::record_slots::RecordSlots<AggregateDef>,
    source_contents:
        crate::record_slots::PagedSlots<crate::source::store_owner::PublishedSourceMembers>,
    /// Current installed composition proofs, shared by immutable store copies.
    compositions: std::sync::Arc<
        BTreeMap<AggregateId, crate::source::store_owner::CompletedMemberComposition>,
    >,
    /// Shared by snapshots of the same aggregate revision; mutations replace it.
    pub(crate) source_facets: std::sync::Arc<
        std::sync::Mutex<
            Option<(
                crate::source::store_owner::SemanticStoreOwnerId,
                crate::source::store_owner::MemberFacets,
            )>,
        >,
    >,
    ids: imbl::OrdMap<AggregateKey, AggregateId>,
    source_ids: imbl::OrdMap<crate::NominalDefinitionIdentity, Option<AggregateId>>,
    pub(super) instances: imbl::OrdMap<AggregateInstanceKey, Vec<AggregateInstanceRecord>>,
    pub(super) counters: AggregateStoreCounters,
    pub(super) revision: u64,
}

#[derive(Clone, Debug)]
pub(super) struct AggregateInstanceRecord {
    pub(super) context: std::sync::Arc<super::AggregateConstructionContext>,
    pub(super) id: AggregateId,
    pub(super) producer: Option<super::instantiation::AggregateProducerIdentity>,
}

impl AggregateStore {
    pub(crate) fn records(&self) -> &crate::record_slots::RecordSlots<AggregateDef> {
        &self.definitions
    }

    pub(crate) fn from_selected_records(
        records: BTreeMap<AggregateId, std::sync::Arc<AggregateDef>>,
        canonical: &Self,
    ) -> Self {
        let mut store = Self::new();
        store.revision = canonical.revision;
        for (&id, record) in &records {
            if let Some(content) = canonical.source_content(id)
                && std::sync::Arc::ptr_eq(record, content.definition())
            {
                store.source_contents.insert(id.0 as usize, content.clone());
            }
            if let Some(proof) = canonical.compositions.get(&id)
                && std::sync::Arc::ptr_eq(proof.definition(), record)
            {
                std::sync::Arc::make_mut(&mut store.compositions).insert(id, proof.clone());
            }
            if canonical.find_key(&record.key) == Some(id) {
                store.ids.insert(record.key.clone(), id);
            }
            if let Some(source) = record.source {
                let holder = canonical
                    .find_source(source)
                    .filter(|holder| records.contains_key(holder))
                    .unwrap_or(id);
                store
                    .source_ids
                    .entry(source.identity)
                    .or_insert(Some(holder));
            }
            if let Some(instance) = &record.instance {
                let state = instance.state();
                let key = state.key();
                if !matches!(state, AggregateInstanceState::Failed(_)) {
                    store
                        .instances
                        .entry(key)
                        .or_default()
                        .push(AggregateInstanceRecord {
                            context: std::sync::Arc::clone(instance.context_arc()),
                            id,
                            producer: canonical
                                .instances
                                .get(&key)
                                .and_then(|bucket| bucket.iter().find(|entry| entry.id == id))
                                .and_then(|entry| entry.producer.clone()),
                        });
                }
            }
        }
        store.definitions = crate::record_slots::RecordSlots::selected(
            records
                .into_iter()
                .map(|(id, record)| (id.0 as usize, record)),
        );
        store
    }

    pub fn new() -> Self {
        Self::default()
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Revisions come from the process-wide sequence: callers restore whole
    /// stores from earlier copies, and a per-store counter would then let the
    /// next mutation repeat a revision already keyed to different content.
    pub(super) fn bump_revision(&mut self) {
        self.revision = jai_base::next_revision();
        self.invalidate_source_facets();
    }

    fn invalidate_source_facets(&mut self) {
        if let Some(cache) = std::sync::Arc::get_mut(&mut self.source_facets)
            && let Ok(slot) = cache.get_mut()
        {
            *slot = None;
        } else {
            self.source_facets = Default::default();
        }
    }

    /// Allocate a definition shell without using its presentation key as an
    /// identity. Local declarations use this before any member types are
    /// constructed, so two declarations with the same spelling remain
    /// distinct. Keyed lookup remains available through `declare` for seeded
    /// and imported definitions.
    pub fn allocate(&mut self, key: AggregateKey) -> AggregateId {
        let id = AggregateId(self.definitions.len() as u32);
        self.definitions
            .push(std::sync::Arc::new(aggregate_shell(id, key)));
        self.bump_revision();
        id
    }

    pub fn declare(&mut self, key: AggregateKey) -> AggregateId {
        if let Some(id) = self.ids.get(&key) {
            return *id;
        }
        let id = self.allocate(key.clone());
        self.ids.insert(key, id);
        id
    }
    pub fn find_key(&self, key: &AggregateKey) -> Option<AggregateId> {
        self.ids.get(key).copied()
    }

    pub(crate) fn bind_issued_key(&mut self, id: AggregateId) -> Option<AggregateId> {
        let key = self.get(id).expect("selected issued aggregate").key.clone();
        self.ids.insert(key, id)
    }
    /// Declare a keyed aggregate and intern its nominal type in the same
    /// identity domain. Callers constructing local declarations should use
    /// `allocate` directly; this helper is for seeded/imported definitions and
    /// explicit semantic fixtures whose key is the owner of identity.
    pub fn intern_type(
        &mut self,
        types: &mut TypeInterner,
        key: AggregateKey,
        arguments: Vec<AggregateArgument>,
    ) -> TypeId {
        let definition = self.declare(key);
        types.intern(Type::Aggregate {
            definition,
            arguments,
        })
    }
    pub fn get(&self, id: AggregateId) -> Option<&std::sync::Arc<AggregateDef>> {
        self.definitions.get(id.0 as usize)
    }
    pub(crate) fn source_content(
        &self,
        id: AggregateId,
    ) -> Option<&crate::source::store_owner::PublishedSourceMembers> {
        self.source_content_with_seen(id, &mut jai_base::HashSet::default())
    }
    /// The issued publication identity, including one whose inputs are no
    /// longer ready. This is provenance for conflict checks, not a ready read.
    pub(crate) fn issued_source_content(
        &self,
        id: AggregateId,
    ) -> Option<&crate::source::store_owner::PublishedSourceMembers> {
        self.source_contents.get(id.0 as usize)
    }
    pub(crate) fn source_content_with_seen(
        &self,
        id: AggregateId,
        visiting: &mut jai_base::HashSet<*const ()>,
    ) -> Option<&crate::source::store_owner::PublishedSourceMembers> {
        let content = self.source_contents.get(id.0 as usize)?;
        if !self
            .get(id)
            .is_some_and(|definition| std::sync::Arc::ptr_eq(definition, content.definition()))
        {
            return None;
        }
        let identity = content.identity();
        if !visiting.insert(identity) {
            return Some(content);
        }
        let inputs_match = content.inputs_match_current_aggregates(self, visiting);
        visiting.remove(&identity);
        inputs_match.then_some(content)
    }

    /// Validate a supplied lexical declaration dependency, not a physical
    /// selection. A composition can shadow that writer without replacing it.
    pub(crate) fn retains_structural_content(
        &self,
        content: &crate::PublishedSourceMembers,
        visiting: &mut jai_base::HashSet<*const ()>,
    ) -> bool {
        let id = content.aggregate_id();
        if !self
            .issued_source_content(id)
            .is_some_and(|issued| issued.same_publication(content))
            || !self.get(id).is_some_and(|current| {
                content.retains_committed_record(current)
                    || self.installed_composition(id).is_some_and(|placement| {
                        std::sync::Arc::ptr_eq(placement.definition(), current)
                            && placement.retains_lexical_content(content)
                    })
            })
        {
            return false;
        }
        let identity = content.identity();
        if !visiting.insert(identity) {
            return true;
        }
        let ready = content.inputs_match_current_aggregates(self, visiting);
        visiting.remove(&identity);
        ready
    }
    pub(crate) fn source_contents(
        &self,
    ) -> impl Iterator<Item = &crate::source::store_owner::PublishedSourceMembers> {
        self.source_contents
            .iter()
            .filter_map(|content| self.source_content(content.aggregate_id()))
    }
    pub(crate) fn clear_source_contents(&mut self) {
        self.source_contents = Default::default();
        self.compositions = Default::default();
        self.invalidate_source_facets();
    }
    pub(crate) fn install_source_content(
        &mut self,
        content: crate::source::store_owner::PublishedSourceMembers,
    ) {
        let id = content.aggregate_id();
        debug_assert!(
            self.get(id)
                .is_some_and(|definition| std::sync::Arc::ptr_eq(definition, content.definition()))
        );
        self.source_contents.insert(id.0 as usize, content);
        self.invalidate_source_facets();
    }
    /// Edit an incomplete source definition. Completed roots and concrete
    /// instances are immutable; refusal leaves their record and revision intact.
    #[track_caller]
    pub fn get_mut(
        &mut self,
        id: AggregateId,
    ) -> Result<&mut AggregateDef, crate::AggregateWriteError> {
        let definition = self
            .get(id)
            .ok_or(crate::AggregateWriteError::Missing(id))?;
        if definition.source_complete || definition.instance_state().is_some() {
            self.counters.rejected_mutations = self.counters.rejected_mutations.saturating_add(1);
            return Err(crate::AggregateWriteError::Internal {
                aggregate: id,
                writer: std::panic::Location::caller(),
            });
        }
        self.source_contents.remove(id.0 as usize);
        self.remove_composition(id);
        self.bump_revision();
        self.definitions
            .get_mut(id.0 as usize)
            .map(std::sync::Arc::make_mut)
            .ok_or(crate::AggregateWriteError::Missing(id))
    }

    /// Install a source-owner-authenticated composition while its store lock is held.
    /// Original source content remains a separate, immutable publication.
    pub(crate) fn install_composed_members(
        &mut self,
        proof: crate::source::store_owner::CompletedMemberComposition,
    ) -> std::sync::Arc<AggregateDef> {
        let id = proof.definition().id;
        let definition = std::sync::Arc::clone(proof.definition());
        let slot = self
            .definitions
            .get_mut(id.0 as usize)
            .expect("the source owner authenticated this slot under its exclusive lock");
        let retired = std::mem::replace(slot, definition);
        std::sync::Arc::make_mut(&mut self.compositions).insert(id, proof);
        self.bump_revision();
        retired
    }
    /// The exact proof installed with this slot, if it is still selected.
    pub(crate) fn installed_composition(
        &self,
        id: AggregateId,
    ) -> Option<&crate::source::store_owner::CompletedMemberComposition> {
        self.compositions.get(&id).filter(|proof| {
            self.get(id)
                .is_some_and(|record| std::sync::Arc::ptr_eq(record, proof.definition()))
        })
    }

    pub(crate) fn installed_compositions(
        &self,
    ) -> impl Iterator<Item = &crate::source::store_owner::CompletedMemberComposition> {
        self.compositions.values().filter(|proof| {
            self.get(proof.definition().id)
                .is_some_and(|record| std::sync::Arc::ptr_eq(record, proof.definition()))
        })
    }

    fn remove_composition(&mut self, id: AggregateId) {
        if self.compositions.contains_key(&id) {
            std::sync::Arc::make_mut(&mut self.compositions).remove(&id);
        }
    }

    pub fn len(&self) -> usize {
        self.definitions.len()
    }

    pub(crate) fn snapshot_entry_count(&self) -> usize {
        self.definitions.len()
            + self.ids.len()
            + self.source_ids.len()
            + self.source_contents.len()
            + self.instances.len()
    }
    pub fn is_empty(&self) -> bool {
        self.definitions.is_empty()
    }
    pub fn iter(&self) -> impl Iterator<Item = &std::sync::Arc<AggregateDef>> {
        self.definitions.iter()
    }
    pub fn counters(&self) -> AggregateStoreCounters {
        self.counters
    }
    pub fn state(&self, id: AggregateId) -> Option<AggregateInstanceState> {
        self.get(id)
            .and_then(|definition| definition.instance_state())
    }
    /// Read semantic fields only from a source definition or a finalized
    /// instance. Constructing and failed shells expose identity through `get`.
    pub fn get_finalized(&self, id: AggregateId) -> Option<&std::sync::Arc<AggregateDef>> {
        self.get(id).filter(|definition| {
            definition
                .instance_state()
                .is_none_or(|state| matches!(state, AggregateInstanceState::Finalized(_)))
        })
    }

    /// Resolve an associated declaration only when it denotes a type value.
    ///
    /// Type aliases retain their declared target in `AggregateDeclaration.ty`;
    /// ordinary associated constants are not type namespace members.
    pub fn associated_type_member(
        &self,
        aggregate: AggregateId,
        name: &str,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Option<TypeId> {
        let definition = self.get_finalized(aggregate)?;
        let template = self.get_finalized(self.template(aggregate))?;
        match crate::aggregates::lookup_associated_declaration(
            definition,
            template,
            name,
            |type_id| types.get_shared(type_id),
            |constant| constants.get_shared(constant),
        ) {
            crate::AssociatedTypeMemberLookup::KnownType(type_id) => Some(type_id),
            crate::AssociatedTypeMemberLookup::Unresolved {
                generic: Some(_),
                cause:
                    crate::AssociatedTypeMemberUnresolvedCause::AssociatedValue { ty }
                    | crate::AssociatedTypeMemberUnresolvedCause::OwnedConstant { ty: Some(ty) },
            } => Some(ty),
            crate::AssociatedTypeMemberLookup::Unresolved { .. }
            | crate::AssociatedTypeMemberLookup::NotType(_) => None,
        }
    }

    /// Resolve a type-valued member path component on an aggregate value.
    pub fn type_member(
        &self,
        aggregate_type: TypeId,
        name: &str,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Option<TypeId> {
        let aggregate_type = match types.get(aggregate_type)? {
            Type::Pointer { pointee, .. } => *pointee,
            Type::Distinct { underlying, .. } => *underlying,
            Type::Aggregate { .. } => aggregate_type,
            _ => return None,
        };
        let Type::Aggregate {
            definition,
            arguments,
        } = types.get(aggregate_type)?
        else {
            return None;
        };
        let aggregate = self.get_finalized(*definition)?;
        let template = self.get_finalized(self.template(*definition))?;
        match crate::aggregates::lookup_associated_type_member(
            aggregate,
            template,
            arguments,
            name,
            |type_id| types.get_shared(type_id),
            |constant| constants.get_shared(constant),
        ) {
            crate::AssociatedTypeMemberLookup::KnownType(type_id) => Some(type_id),
            crate::AssociatedTypeMemberLookup::Unresolved {
                generic: Some(_),
                cause: crate::AssociatedTypeMemberUnresolvedCause::AssociatedValue { ty },
            } => Some(ty),
            crate::AssociatedTypeMemberLookup::Unresolved { .. }
            | crate::AssociatedTypeMemberLookup::NotType(_) => None,
        }
    }

    /// Remove definitions declared after `len`, preserving existing aggregate
    /// identities. A remap transaction journals edits to existing definitions
    /// separately before calling this append-only rollback primitive.
    pub fn truncate(&mut self, len: usize) {
        if len >= self.definitions.len() {
            return;
        }
        self.bump_revision();
        self.definitions.truncate(len);
        self.source_contents.truncate(len);
        if self.compositions.keys().any(|id| id.0 as usize >= len) {
            std::sync::Arc::make_mut(&mut self.compositions).retain(|id, _| (id.0 as usize) < len);
        }
        let removed = self
            .ids
            .iter()
            .filter(|(_, id)| id.0 as usize >= len)
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        for key in removed {
            self.ids.remove(&key);
        }
        let displaced = self
            .source_ids
            .iter()
            .filter(|(_, holder)| holder.is_some_and(|id| id.0 as usize >= len))
            .map(|(identity, _)| *identity)
            .collect::<Vec<_>>();
        let changed = !displaced.is_empty();
        for identity in displaced {
            self.source_ids.insert(identity, None);
        }
        if changed {
            for definition in self.definitions.iter() {
                if let Some(source) = definition.source {
                    self.source_ids
                        .entry(source.identity)
                        .or_default()
                        .get_or_insert(definition.id);
                }
            }
        }
        let affected = self
            .instances
            .iter()
            .filter(|(_, records)| records.iter().any(|r| r.id.0 as usize >= len))
            .map(|(key, _)| *key)
            .collect::<Vec<_>>();
        for key in affected {
            let records = self
                .instances
                .get_mut(&key)
                .expect("affected instance bucket");
            records.retain(|r| (r.id.0 as usize) < len);
            if records.is_empty() {
                self.instances.remove(&key);
            }
        }
    }
    pub fn find_source(&self, source: AggregateSourceId) -> Option<AggregateId> {
        self.source_ids
            .get(&source.identity)
            .copied()
            .flatten()
            .filter(|id| {
                self.get(*id)
                    .and_then(|definition| definition.source)
                    .is_some_and(|candidate| candidate.identity == source.identity)
            })
    }
    /// Publish stable provenance for a definition and rebase its member
    /// identities onto that same declaration owner.
    #[track_caller]
    pub fn set_source(
        &mut self,
        id: AggregateId,
        source: AggregateSourceId,
    ) -> Result<(), crate::AggregateWriteError> {
        let definition = self
            .get(id)
            .ok_or(crate::AggregateWriteError::Missing(id))?;
        if definition.instance_state().is_some() {
            self.counters.rejected_mutations = self.counters.rejected_mutations.saturating_add(1);
            return Err(crate::AggregateWriteError::Internal {
                aggregate: id,
                writer: std::panic::Location::caller(),
            });
        }
        let previous = self.get(id).and_then(|definition| definition.source);
        if previous == Some(source) {
            if self.source_ids.get(&source.identity) != Some(&Some(id)) {
                self.source_ids.insert(source.identity, Some(id));
                self.bump_revision();
            }
            return Ok(());
        }
        if self
            .get(id)
            .is_some_and(|definition| definition.source_complete)
        {
            self.counters.rejected_mutations = self.counters.rejected_mutations.saturating_add(1);
            return Err(crate::AggregateWriteError::Internal {
                aggregate: id,
                writer: std::panic::Location::caller(),
            });
        }
        if let Some(previous) = previous.filter(|previous| previous.identity != source.identity) {
            self.unindex_source(previous.identity, id);
        }
        Self::rebase_definition_source(self.get_mut(id)?, source);
        self.source_ids.insert(source.identity, Some(id));
        Ok(())
    }

    pub(crate) fn rebase_definition_source(
        definition: &mut AggregateDef,
        source: AggregateSourceId,
    ) {
        let previous_abi = definition.source.is_some_and(|source| {
            matches!(
                source.identity,
                crate::NominalDefinitionIdentity::CompilerAbi { .. }
            )
        });
        definition.source = Some(source);
        // Derive schema traits when ABI provenance is assigned or removed,
        // before any reader captures the rebased definition.
        if previous_abi
            || matches!(
                source.identity,
                crate::NominalDefinitionIdentity::CompilerAbi { .. }
            )
        {
            let (base, kind) = source.identity.code_node_traits();
            definition.code_node_base = base;
            definition.code_node_kind = kind.and_then(|kind| kind.into_code_node_kind());
        }
        if let super::AggregateBodyMemberPublication::Complete(members) =
            &mut definition.body_members
        {
            for member in &mut members.members {
                match member {
                    super::AggregateBodyMemberRecord::TemplateField(member) => {
                        member.identity.source = source;
                        Self::rebase_member_source_sites(member, source);
                    },
                    super::AggregateBodyMemberRecord::ConcreteField(member) => {
                        member.identity.source = source;
                        Self::rebase_member_source_sites(member, source);
                    },
                    super::AggregateBodyMemberRecord::Associated { record, .. } => {
                        record.identity.source = source;
                        Self::rebase_member_source_sites(record, source);
                    },
                }
            }
        }
    }

    fn rebase_member_source_sites<P>(
        member: &mut super::AggregateMemberRecord<P>,
        source: AggregateSourceId,
    ) {
        match &mut member.source {
            super::AggregateMemberSourceSite::Source(_) => {},
            super::AggregateMemberSourceSite::TokenSource { owner, .. }
            | super::AggregateMemberSourceSite::CompilerOwned { owner } => *owner = source,
        }
        if let super::AggregateMemberOrigin::Composed { occurrence, .. } = &mut member.origin {
            occurrence.source = source;
        }
    }
    /// Drop `id` from the source index. A source identity is shared by every
    /// definition of one declaration (an earlier pass or another unit's copy),
    /// so the entry moves to a remaining holder instead of disappearing.
    pub(super) fn unindex_source(
        &mut self,
        identity: crate::NominalDefinitionIdentity,
        id: AggregateId,
    ) {
        if self.source_ids.get(&identity) != Some(&Some(id)) {
            return;
        }
        let holder = self.iter().find(|definition| {
            definition.id != id
                && definition
                    .source
                    .is_some_and(|source| source.identity == identity)
        });
        self.source_ids
            .insert(identity, holder.map(|definition| definition.id));
    }
    pub fn restore(&mut self, id: AggregateId, definition: std::sync::Arc<AggregateDef>) {
        self.replace_definition_unchecked(id, definition);
        self.bump_revision();
    }

    fn replace_definition_unchecked(
        &mut self,
        id: AggregateId,
        mut definition: std::sync::Arc<AggregateDef>,
    ) {
        self.source_contents.remove(id.0 as usize);
        self.remove_composition(id);
        if let Some(previous) = self.get(id).and_then(|definition| definition.source) {
            self.unindex_source(previous.identity, id);
        }
        if let Some(source) = definition.source {
            self.source_ids.insert(source.identity, Some(id));
        }
        if definition.id != id {
            std::sync::Arc::make_mut(&mut definition).id = id;
        }
        if let Some(slot) = self.definitions.get_mut(id.0 as usize) {
            *slot = definition;
        }
    }

    pub(crate) fn reserve_source_slots(&mut self, identities: &[crate::NominalDefinitionIdentity]) {
        let mut changed = false;
        for identity in identities {
            if let imbl::ordmap::Entry::Vacant(entry) = self.source_ids.entry(*identity) {
                entry.insert(None);
                changed = true;
            }
        }
        if changed {
            self.bump_revision();
        }
    }

    pub(crate) fn source_holder(
        &self,
        identity: &crate::NominalDefinitionIdentity,
    ) -> Option<Option<AggregateId>> {
        self.source_ids.get(identity).copied()
    }

    /// The owner-held preflight has checked every slot and reserved index key.
    /// Swapping leaves displaced records in the caller's retirement buffer.
    pub(crate) fn install_reserved_definitions(
        &mut self,
        definitions: &mut [(AggregateId, std::sync::Arc<AggregateDef>)],
        index_updates: &[(crate::NominalDefinitionIdentity, Option<AggregateId>)],
        revision: u64,
    ) {
        for (id, definition) in definitions {
            if !std::sync::Arc::ptr_eq(&self.definitions[id.0 as usize], definition) {
                self.source_contents.remove(id.0 as usize);
                self.remove_composition(*id);
            }
            std::mem::swap(&mut self.definitions[id.0 as usize], definition);
        }
        for (identity, holder) in index_updates {
            *self
                .source_ids
                .get_mut(identity)
                .expect("preflight reserved source key") = *holder;
        }
        self.revision = revision;
        self.invalidate_source_facets();
    }
    pub fn find_canonical(
        &self,
        kind: super::AggregateKind,
        qualified_name: &str,
    ) -> Option<AggregateId> {
        self.ids
            .get(&AggregateKey {
                kind,
                qualified_name: qualified_name.into(),
                source_fingerprint: 0,
            })
            .copied()
    }

    /// Find a declaration by presentation name when the caller is performing
    /// ordinary name lookup rather than resolving a compiler-owned nominal.
    /// Callers carrying an aggregate or source identity must use that identity
    /// instead; this fallback intentionally cannot distinguish same-spelled
    /// definitions.
    pub fn find_named(
        &self,
        kind: super::AggregateKind,
        qualified_name: &str,
    ) -> Option<AggregateId> {
        self.find_canonical(kind, qualified_name).or_else(|| {
            self.definitions
                .indexed()
                .find(|(_, definition)| {
                    definition.key.kind == kind && definition.key.qualified_name == qualified_name
                })
                .map(|(index, _)| AggregateId(index as u32))
        })
    }

    pub fn template(&self, id: AggregateId) -> AggregateId {
        self.get(id)
            .and_then(|definition| definition.template)
            .unwrap_or(id)
    }
    pub fn definition_for_type(
        &self,
        types: &TypeInterner,
        type_id: TypeId,
    ) -> Option<&AggregateDef> {
        match types.get(type_id) {
            Some(Type::Aggregate { definition, .. }) => self
                .get_finalized(*definition)
                .map(|definition| &**definition),
            _ => None,
        }
    }
    pub fn verify(&self) -> Result<(), String> {
        for (index, definition) in self.definitions.indexed() {
            let id = AggregateId(index as u32);
            if definition.id != id
                || self.ids.get(&definition.key).is_some_and(|mapped| {
                    self.get(*mapped)
                        .is_none_or(|candidate| candidate.key != definition.key)
                })
            {
                return Err(format!("aggregate {index} is not canonical"));
            }
            if let Some(source) = definition.source
                && self
                    .source_ids
                    .get(&source.identity)
                    .and_then(|mapped| *mapped)
                    .and_then(|mapped| self.get(mapped))
                    .and_then(|mapped| mapped.source)
                    .is_none_or(|mapped| mapped.identity != source.identity)
            {
                return Err(format!(
                    "aggregate {index} ({:?}) has unindexed source identity {source:?}, index={:?} ({:?})",
                    definition.key,
                    self.source_ids.get(&source.identity),
                    self.source_ids
                        .get(&source.identity)
                        .and_then(|mapped| *mapped)
                        .and_then(|mapped| self.get(mapped))
                        .map(|definition| &definition.key)
                ));
            }
            let physical_aggregate = matches!(
                definition.key.kind,
                super::AggregateKind::Struct | super::AggregateKind::Union
            );
            let field_records = if physical_aggregate {
                definition.field_records().ok()
            } else {
                None
            };
            let has_template_fields = field_records.is_some_and(|fields| {
                fields
                    .iter()
                    .any(|member| matches!(member, super::FieldMemberRef::Template(_)))
            });
            let has_concrete_fields = field_records.is_some_and(|fields| {
                fields
                    .iter()
                    .any(|member| matches!(member, super::FieldMemberRef::Concrete(_)))
            });
            if matches!(
                definition.instance_state(),
                Some(AggregateInstanceState::Finalized(_))
            ) && physical_aggregate
                && (field_records.is_none() || has_template_fields)
            {
                return Err(format!(
                    "aggregate {index} ({:?}) has no concrete field product",
                    definition.key
                ));
            }
            if matches!(
                definition.instance_state(),
                Some(AggregateInstanceState::Finalized(_))
            ) && matches!(
                definition.key.kind,
                super::AggregateKind::Enum | super::AggregateKind::EnumFlags
            ) && definition.enum_members().is_err()
            {
                return Err(format!(
                    "aggregate {index} ({:?}) has no completed enum product",
                    definition.key
                ));
            }
            if definition.instance_state().is_none() && has_concrete_fields {
                return Err(format!(
                    "source aggregate {index} ({:?}) carries concrete fields",
                    definition.key
                ));
            }
            if matches!(
                definition.instance_state(),
                Some(
                    AggregateInstanceState::Constructor(_)
                        | AggregateInstanceState::Constructing(_)
                        | AggregateInstanceState::Failed(_)
                )
            ) && has_concrete_fields
            {
                return Err(format!(
                    "aggregate {index} ({:?}) publishes concrete fields before finalization",
                    definition.key
                ));
            }
            match definition.instance_state() {
                Some(AggregateInstanceState::Constructor(key)) => {
                    if definition.source_complete
                        || definition.parameters.is_empty()
                        || !definition
                            .instance_context()
                            .is_some_and(|context| context.own_arguments().is_empty())
                        || !definition
                            .source
                            .is_some_and(|source| source.matches_instance(key))
                    {
                        return Err(format!(
                            "aggregate {index} has an invalid unapplied constructor state"
                        ));
                    }
                },
                Some(AggregateInstanceState::Constructing(key)) => {
                    if definition.source_complete
                        || !definition
                            .source
                            .is_some_and(|source| source.matches_instance(key))
                    {
                        return Err(format!(
                            "aggregate {index} has an invalid constructing instance state"
                        ));
                    }
                },
                Some(AggregateInstanceState::Finalized(key)) => {
                    if !definition.source_complete
                        || !definition
                            .source
                            .is_some_and(|source| source.matches_instance(key))
                    {
                        return Err(format!(
                            "aggregate {index} has an invalid finalized instance state"
                        ));
                    }
                },
                Some(AggregateInstanceState::Failed(key))
                    if definition.source_complete
                        || definition
                            .source
                            .is_some_and(|source| source.matches_instance(key)) =>
                {
                    return Err(format!(
                        "aggregate {index} has an invalid failed instance state"
                    ));
                },
                Some(AggregateInstanceState::Failed(_)) | None => {},
            }
            // Duplicate names can be conditionally present behind `#if` or
            // generated branches. Their legality is a later semantic pass
            // after compile-time conditions are evaluated, not a skeleton
            // store invariant.
        }
        for (key, records) in &self.instances {
            for record in records {
                let Some(definition) = self.get(record.id) else {
                    return Err(format!("instance key {:?} points outside definitions", key));
                };
                if !definition
                    .source
                    .is_some_and(|source| source.matches_instance(*key))
                    || !matches!(
                        definition.instance_state(),
                        Some(AggregateInstanceState::Constructor(candidate) | AggregateInstanceState::Constructing(candidate) | AggregateInstanceState::Finalized(candidate))
                            if candidate == *key
                    )
                {
                    return Err(format!(
                        "instance {} is not indexed by its persistent key",
                        record.id.0
                    ));
                }
            }
        }
        Ok(())
    }
}

fn aggregate_shell(id: AggregateId, key: AggregateKey) -> AggregateDef {
    AggregateDef {
        id,
        allocation_identity: crate::PrivateNominalIdentity::fresh(),
        key,
        source: None,
        code_node_base: false,
        code_node_kind: None,
        template: None,
        anonymous: false,
        parameters: Vec::new(),
        variadic: false,
        underlying: None,
        source_complete: false,
        lexically_local: false,
        foreign: false,
        source_body_fingerprint: [0; 32],
        instance: None,
        specified: false,
        union_tag: None,
        no_padding: false,
        alignment: None,
        context_extent: None,
        type_info_policy: TypeInfoPolicy::default(),
        body_members: super::AggregateBodyMemberPublication::Pending,
        enum_members: crate::EnumMemberPublication::Pending,
        interface_requirements: super::InterfaceMemberPublication::Pending,
        notes: Vec::new(),
    }
}
