use std::collections::BTreeMap;
use std::sync::Arc;

use crate::{
    AllocationIdentity, AllocationReferenceKey, FrozenTarget, NormalizedSpecialization,
    NormalizedValueKey, ProcedureSpecializationSlot, ReferenceValueKey, SemanticFingerprint,
    StorageKeyRun, StorageValueKey, TargetSpec, TypeId,
};

#[cfg(test)]
mod tests;

/// A metadata reference already encoded by its immutable semantic owner.
/// No emitted symbol, current image digest, or process-local handle belongs here.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum OutputReference {
    Null,
    Absolute(num_bigint::BigInt),
    Allocation(AllocationReferenceKey),
    Procedure(Box<[u8]>),
    NativeCallback {
        entry: AllocationIdentity,
        callable: Box<[u8]>,
    },
    ForeignProcedure(Box<[u8]>),
    Code(Box<[u8]>),
    Type(Box<[u8]>),
    TypeInfo(Box<[u8]>),
    AnyWitness(Box<[u8]>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum CodeOutputContext {
    Scope(jai_codetree::ScopeRef),
    Syntax(jai_codetree::CodeSyntaxContextId),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct CodeOutputContextIdentity {
    pub store: crate::SemanticStoreOwnerId,
    pub source: jai_codetree::CodeSemanticOwner,
    pub context: CodeOutputContext,
}

/// Selected graph preparation before any reference-bearing symbol is named.
/// Visits must follow explicit roots, selected edges, and member/element order.
pub struct OutputProjectionBuilder {
    hasher: blake3::Hasher,
    material: Option<Vec<u8>>,
    target: FrozenTarget,
    allocations: BTreeMap<AllocationIdentity, u64>,
    allocation_preparations: BTreeMap<AllocationIdentity, u64>,
    code_revisions: BTreeMap<jai_codetree::CodeRevisionIdentity, u64>,
    code_nodes: BTreeMap<(jai_codetree::CodeRevisionIdentity, jai_codetree::CodeNodeId), u64>,
    code_occurrences: BTreeMap<
        (
            jai_codetree::CodeRevisionIdentity,
            jai_codetree::CodeNodeId,
            jai_codetree::CodeOccurrenceRole,
        ),
        u64,
    >,
    code_contexts: BTreeMap<CodeOutputContextIdentity, u64>,
    sources: BTreeMap<jai_base::UnitInstanceKey, u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CodeOutputProjectionError<E> {
    InvalidNode(jai_codetree::CodeNodeId),
    Preparation(E),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ValueProjectionError<E> {
    Target {
        expected: Box<TargetSpec>,
        actual: Box<TargetSpec>,
    },
    Type(E),
    Reference(E),
    UnpreparedAllocation(AllocationIdentity),
}

/// One sealed projection shared by definitions, imported stubs and relocations.
/// The local lookup table is not serialized or traversed to determine output.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedAllocationProjection {
    digest: SemanticFingerprint,
    material: Option<Arc<[u8]>>,
    target: FrozenTarget,
    allocations: BTreeMap<AllocationIdentity, u64>,
    code_revisions: BTreeMap<jai_codetree::CodeRevisionIdentity, u64>,
    code_nodes: BTreeMap<(jai_codetree::CodeRevisionIdentity, jai_codetree::CodeNodeId), u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ExportedAllocationReference {
    pub image: SemanticFingerprint,
    pub ordinal: u64,
    pub displacement: i128,
}

impl OutputProjectionBuilder {
    pub fn new(target: &FrozenTarget) -> Self {
        Self::with_material_retention(target, None)
    }

    /// Retain the exact selected output encoding as well as its digest.
    ///
    /// Append the complete explicit root set with `append_value`, `append_storage`
    /// or the corresponding selected-record operations. A value's reference bytes
    /// alone omit the Code/context/capture records prepared while encoding it.
    /// `finish().exact_material()` exposes that enclosing encoding without another
    /// graph traversal or codec. Retention costs the encoded byte extent; ordinary
    /// digest-only outputs need not keep it.
    pub fn new_exact(target: &FrozenTarget) -> Self {
        Self::with_material_retention(target, Some(Vec::new()))
    }

    fn with_material_retention(target: &FrozenTarget, material: Option<Vec<u8>>) -> Self {
        let mut output = Self {
            hasher: blake3::Hasher::new(),
            material,
            target: target.clone(),
            allocations: BTreeMap::new(),
            allocation_preparations: BTreeMap::new(),
            code_revisions: BTreeMap::new(),
            code_nodes: BTreeMap::new(),
            code_occurrences: BTreeMap::new(),
            code_contexts: BTreeMap::new(),
            sources: BTreeMap::new(),
        };
        output.write(b"jai-selected-output-projection-v1\0");
        output.write(&target.fingerprint().0);
        output
    }

    /// `origin` is the selected source record identity, before emitted naming.
    /// Resolve every reference before changing the graph, so a refused A can
    /// be retried after B commits without retaining tentative ordinal choices.
    pub fn append_storage<R, E>(
        &mut self,
        origin: SemanticFingerprint,
        value: &StorageValueKey<R>,
        mut project: impl FnMut(&R) -> Result<OutputReference, E>,
    ) -> Result<(), E> {
        let references = value
            .references()
            .iter()
            .map(|reference| project(&reference.interpretation))
            .collect::<Result<Vec<_>, E>>()?;

        self.write(&[0]);
        self.write(&origin.0);
        self.storage(value, &references);
        Ok(())
    }

    /// Refused values discard tentative reference graphs and ordinal assignments.
    /// Local universe, type and metadata handles are never hashed as output.
    pub fn append_value<T, R, E>(
        &mut self,
        origin: SemanticFingerprint,
        value: &NormalizedValueKey<T, R>,
        type_identity: impl FnMut(&mut Self, &T) -> Result<Vec<u8>, E>,
        mut reference_identity: impl FnMut(&mut Self, &R) -> Result<OutputReference, E>,
    ) -> Result<(), ValueProjectionError<E>> {
        let identity =
            self.value_identity_bytes(value, type_identity, |output, _, reference| {
                reference_identity(output, reference)
            })?;
        self.write(&[2]);
        self.write(&origin.0);
        self.write(&identity);
        Ok(())
    }

    /// Encode a value inside this output's allocation namespace without sealing it.
    /// The result includes reference ordinals, not the graph records they name.
    /// For an exact structural key, append the selected roots and consume the
    /// enclosing output's `exact_material` instead.
    /// Reference callbacks receive the canonical group in this value's retained
    /// storage, so equal keys do not select one another's original custody.
    pub fn value_identity_bytes<T, R, E>(
        &mut self,
        value: &NormalizedValueKey<T, R>,
        mut type_identity: impl FnMut(&mut Self, &T) -> Result<Vec<u8>, E>,
        mut reference_identity: impl FnMut(&mut Self, usize, &R) -> Result<OutputReference, E>,
    ) -> Result<Vec<u8>, ValueProjectionError<E>> {
        if value.domain.target != *self.target.semantic() {
            return Err(ValueProjectionError::Target {
                expected: Box::new(*self.target.semantic()),
                actual: Box::new(value.domain.target),
            });
        }
        self.transaction(|output| {
            let ty = type_identity(output, &value.ty).map_err(ValueProjectionError::Type)?;
            let storage = value.storage.try_map_reference_groups(|group, reference| {
                reference_identity(output, group, reference)
                    .map_err(ValueProjectionError::Reference)
            })?;
            let mut identity = Vec::new();
            encode_bytes(&mut identity, &ty);
            let result = encode_storage(
                &mut identity,
                &storage,
                storage
                    .references()
                    .iter()
                    .map(|reference| &reference.interpretation),
                None,
                |allocation| {
                    Ok::<_, std::convert::Infallible>(output.allocation_ordinal(allocation))
                },
            );
            result.unwrap_or_else(|never| match never {});
            Ok(identity)
        })
    }

    /// Visit the complete selected value before assigning its emitted name.
    /// The slot is part of output identity; its source/custody remains borrowed
    /// from the selected specialization owner.
    pub fn append_specialization<E>(
        &mut self,
        origin: SemanticFingerprint,
        specialization: NormalizedSpecialization<'_>,
        type_identity: impl FnMut(&mut Self, &TypeId) -> Result<Vec<u8>, E>,
        mut reference_identity: impl FnMut(&mut Self, &ReferenceValueKey) -> Result<OutputReference, E>,
    ) -> Result<Vec<u8>, ValueProjectionError<E>> {
        let value = self.value_identity_bytes(
            specialization.value,
            type_identity,
            |output, _, reference| reference_identity(output, reference),
        )?;
        self.write(&[2]);
        self.write(&origin.0);
        self.write(&value);
        self.write(&[3]);
        let mut slot = Vec::new();
        encode_specialization_slot(&mut slot, specialization.slot);
        self.write(&slot);
        let mut identity = b"jai-output-specialization-v1\0".to_vec();
        identity.extend_from_slice(&origin.0);
        encode_bytes(&mut identity, &value);
        encode_bytes(&mut identity, &slot);
        Ok(identity)
    }

    pub fn append_type_specialization<E>(
        &mut self,
        origin: SemanticFingerprint,
        slot: ProcedureSpecializationSlot,
        ty: TypeId,
        mut type_identity: impl FnMut(&mut Self, &TypeId) -> Result<Vec<u8>, E>,
    ) -> Result<Vec<u8>, ValueProjectionError<E>> {
        let identity = self
            .transaction(|output| type_identity(output, &ty))
            .map_err(ValueProjectionError::Type)?;
        self.write(&[5]);
        self.write(&origin.0);
        let mut slot_identity = Vec::new();
        encode_specialization_slot(&mut slot_identity, slot);
        self.write(&slot_identity);
        self.bytes(&identity);
        let mut projected = b"jai-output-type-specialization-v1\0".to_vec();
        projected.extend_from_slice(&origin.0);
        encode_bytes(&mut projected, &slot_identity);
        encode_bytes(&mut projected, &identity);
        Ok(projected)
    }

    fn storage<'a, R>(
        &mut self,
        value: &StorageValueKey<R>,
        references: impl IntoIterator<Item = &'a OutputReference>,
    ) {
        let mut identity = Vec::new();
        let result = encode_storage(&mut identity, value, references, None, |allocation| {
            Ok::<_, std::convert::Infallible>(self.allocation_ordinal(allocation))
        });
        result.unwrap_or_else(|never| match never {});
        self.write(&identity);
    }

    /// Selected executable edges are graph records, not final linker symbols.
    pub fn append_edge(&mut self, source: SemanticFingerprint, destination: SemanticFingerprint) {
        self.write(&[1]);
        self.write(&source.0);
        self.write(&destination.0);
    }

    /// A selected graph record in the output owner's explicit canonical order.
    /// The record must contain source identities and graph ordinals, not names.
    pub fn append_record(&mut self, record: &[u8]) {
        self.write(&[4]);
        self.bytes(record);
    }

    /// The actual output target against which selected reference meaning is
    /// authenticated; this does not demand a backing allocation's bytes.
    pub fn target(&self) -> &FrozenTarget {
        &self.target
    }

    /// Prepare one selected allocation's actual backing in the output graph.
    ///
    /// The caller follows the original storage owner and appends its complete
    /// selected backing and referenced values through this builder. The allocation
    /// correspondence is reserved before that traversal, so aliases and legal
    /// back-references share it. Refusal rolls back the backing records and every
    /// correspondence assigned by the attempted traversal.
    pub fn prepare_allocation<E>(
        &mut self,
        allocation: AllocationIdentity,
        prepare: impl FnOnce(&mut Self) -> Result<(), E>,
    ) -> Result<u64, E> {
        if self.allocation_preparations.contains_key(&allocation) {
            return Ok(self.allocation_ordinal(allocation));
        }
        self.transaction(|output| {
            let ordinal = output.allocation_ordinal(allocation);
            let preparation = output.allocation_preparations.len() as u64;
            output
                .allocation_preparations
                .insert(allocation, preparation);
            output.write(&[9]);
            output.number(ordinal);
            prepare(output)?;
            output.write(&[10]);
            Ok(ordinal)
        })
    }

    /// Whether this transaction has reserved the allocation's backing traversal.
    ///
    /// A reservation includes an active traversal, allowing legal cycles.
    pub fn allocation_is_prepared(&self, allocation: AllocationIdentity) -> bool {
        self.allocation_preparations.contains_key(&allocation)
    }

    /// Append an allocation's selected backing through the shared storage codec.
    ///
    /// The callback observes the actual backing after the allocation has been
    /// reserved, and projects its references through this builder. It returns
    /// the alignment and storage observation with projected reference values.
    pub fn prepare_allocation_storage<E>(
        &mut self,
        allocation: AllocationIdentity,
        prepare: impl FnOnce(&mut Self) -> Result<(u64, StorageValueKey<OutputReference>), E>,
    ) -> Result<u64, E> {
        self.prepare_allocation(allocation, |output| {
            output.write(&[11]);
            let (alignment, storage) = prepare(output)?;
            output.write(&[12]);
            output.number(alignment);
            output.storage(
                &storage,
                storage
                    .references()
                    .iter()
                    .map(|reference| &reference.interpretation),
            );
            Ok(())
        })
    }

    /// Prepare the immutable capture/source product retained by selected syntax.
    /// This does not select or export any syntax node from that revision.
    /// Composite and interior Code may retain several such source products.
    ///
    /// The correspondence is reserved before following captured references.
    /// Refusal rolls back the records and all nested correspondence assignments.
    pub fn prepare_code_revision<E>(
        &mut self,
        tree: &jai_codetree::PublishedCodeTree,
        prepare: impl FnOnce(&mut Self) -> Result<(), E>,
    ) -> Result<u64, E> {
        let revision = tree.revision_identity();
        if let Some(ordinal) = self.code_revisions.get(&revision) {
            return Ok(*ordinal);
        }
        self.transaction(|output| {
            let ordinal = output.code_revisions.len() as u64;
            output.code_revisions.insert(revision, ordinal);
            output.write(&[6]);
            output.number(ordinal);
            prepare(output)?;
            Ok(ordinal)
        })
    }

    /// Aliases retain exact revision/node identity; equal-content
    /// recaptures remain distinct. Local identities only index graph ordinals.
    /// The first revision visit appends its portable context and captured values;
    /// the first node visit appends its record and visits edges in field order.
    pub fn prepare_code_node<E>(
        &mut self,
        tree: &jai_codetree::PublishedCodeTree,
        node: jai_codetree::CodeNodeId,
        prepare_revision: impl FnOnce(&mut Self) -> Result<(), E>,
        prepare_node: impl FnOnce(&mut Self, &jai_codetree::CodeNode) -> Result<(), E>,
    ) -> Result<(), CodeOutputProjectionError<E>> {
        let revision = tree.revision_identity();
        if self.code_nodes.contains_key(&(revision, node)) {
            return Ok(());
        }
        let source = tree
            .node(node)
            .map_err(|_| CodeOutputProjectionError::InvalidNode(node))?;
        self.transaction(|output| {
            let nodes = output.code_nodes.len() as u64;
            // Publish the correspondence before visiting captures or edges, which
            // can point back to this node in the same immutable graph.
            output.code_nodes.insert((revision, node), nodes);
            let revision_ordinal = output.prepare_code_revision(tree, prepare_revision)?;
            output.write(&[7]);
            output.number(revision_ordinal);
            output.number(nodes);
            prepare_node(output, source)
        })
        .map_err(CodeOutputProjectionError::Preparation)
    }

    /// Reserve a Code node in one syntactic role before following its edges.
    ///
    /// Repeated visits with the same role share this correspondence; a shared
    /// node in a different role is processed independently. The callback
    /// returns its prepared Code-node reference. A refusal rolls back the
    /// occurrence and all nested graph preparations.
    pub fn prepare_code_occurrence<E>(
        &mut self,
        tree: &jai_codetree::PublishedCodeTree,
        node: jai_codetree::CodeNodeId,
        role: jai_codetree::CodeOccurrenceRole,
        prepare: impl FnOnce(&mut Self) -> Result<Box<[u8]>, E>,
    ) -> Result<(), E> {
        let key = (tree.revision_identity(), node, role);
        if self.code_occurrences.contains_key(&key) {
            return Ok(());
        }
        self.transaction(|output| {
            let ordinal = output.code_occurrences.len() as u64;
            output.code_occurrences.insert(key, ordinal);
            let reference = prepare(output)?;
            output.append_record(b"jai-code-occurrence-v1\0");
            output.append_record(&ordinal.to_le_bytes());
            output.append_record(&reference);
            output.append_record(match role {
                jai_codetree::CodeOccurrenceRole::Expression => b"expression".as_slice(),
                jai_codetree::CodeOccurrenceRole::SyntaxName => b"syntax-name".as_slice(),
                jai_codetree::CodeOccurrenceRole::StructArgument => b"struct-argument".as_slice(),
                jai_codetree::CodeOccurrenceRole::Description => b"description".as_slice(),
                jai_codetree::CodeOccurrenceRole::CompoundTargets(
                    jai_codetree::CodeArgumentModifier::None,
                ) => b"compound-unspecified".as_slice(),
                jai_codetree::CodeOccurrenceRole::CompoundTargets(
                    jai_codetree::CodeArgumentModifier::Declare,
                ) => b"compound-declare".as_slice(),
                jai_codetree::CodeOccurrenceRole::CompoundTargets(
                    jai_codetree::CodeArgumentModifier::Assign,
                ) => b"compound-assign".as_slice(),
            });
            Ok(())
        })
    }

    /// Run one output preparation atomically within this correspondence.
    ///
    /// A refusal restores all records and reserved identities created by the
    /// operation, including nested preparations.
    pub(crate) fn transaction<T, E>(
        &mut self,
        prepare: impl FnOnce(&mut Self) -> Result<T, E>,
    ) -> Result<T, E> {
        let hasher = self.hasher.clone();
        let material = self.material.as_ref().map(Vec::len);
        let allocations = self.allocations.len() as u64;
        let allocation_preparations = self.allocation_preparations.len() as u64;
        let revisions = self.code_revisions.len() as u64;
        let nodes = self.code_nodes.len() as u64;
        let occurrences = self.code_occurrences.len() as u64;
        let contexts = self.code_contexts.len() as u64;
        let sources = self.sources.len() as u64;
        let result = prepare(self);
        if result.is_err() {
            self.hasher = hasher;
            if let Some(length) = material {
                self.material
                    .as_mut()
                    .expect("a transaction preserves its output retention policy")
                    .truncate(length);
            }
            self.allocations.retain(|_, ordinal| *ordinal < allocations);
            self.allocation_preparations
                .retain(|_, ordinal| *ordinal < allocation_preparations);
            self.code_revisions
                .retain(|_, ordinal| *ordinal < revisions);
            self.code_nodes.retain(|_, ordinal| *ordinal < nodes);
            self.code_occurrences
                .retain(|_, ordinal| *ordinal < occurrences);
            self.code_contexts.retain(|_, ordinal| *ordinal < contexts);
            self.sources.retain(|_, ordinal| *ordinal < sources);
        }
        result
    }

    /// Prepare a selected portable source attachment once in this output namespace.
    ///
    /// Nominal/type leaves retain only the returned ordered reference. Equality
    /// uses the complete selected key; hashes and local owner IDs are not source-map
    /// authority. Binding material is shared by the key and encoded only on its
    /// first visit. Refused outer projections roll this preparation back.
    pub fn prepare_source_identity(&mut self, source: &jai_base::UnitInstanceKey) -> u64 {
        if let Some(ordinal) = self.sources.get(source) {
            return *ordinal;
        }
        let ordinal = self.sources.len() as u64;
        self.sources.insert(source.clone(), ordinal);
        self.append_record(b"jai-selected-source-record-v1\0");
        self.append_record(&source.identity_material());
        ordinal
    }

    pub fn code_reference(&self, reference: &crate::CodeReferenceKey) -> Option<OutputReference> {
        code_reference(&self.code_revisions, &self.code_nodes, reference)
    }

    pub fn code_node_reference(
        &self,
        tree: &jai_codetree::PublishedCodeTree,
        node: jai_codetree::CodeNodeId,
    ) -> Option<OutputReference> {
        code_node_reference(
            &self.code_revisions,
            &self.code_nodes,
            tree.revision_identity(),
            node,
            crate::CodeReferenceKind::Node,
        )
    }

    /// Exact lexical and hygiene contexts share the Code graph's visit order.
    /// Local source/context handles are lookup keys, never output records.
    pub fn prepare_code_context<E>(
        &mut self,
        context: CodeOutputContextIdentity,
        prepare: impl FnOnce(&mut Self) -> Result<(), E>,
    ) -> Result<u64, E> {
        if let Some(ordinal) = self.code_contexts.get(&context) {
            return Ok(*ordinal);
        }
        self.transaction(|output| {
            let ordinal = output.code_contexts.len() as u64;
            output.code_contexts.insert(context, ordinal);
            output.write(&[8]);
            output.number(ordinal);
            prepare(output)?;
            Ok(ordinal)
        })
    }

    pub fn finish(self) -> PreparedAllocationProjection {
        PreparedAllocationProjection {
            digest: SemanticFingerprint(*self.hasher.finalize().as_bytes()),
            material: self.material.map(Arc::from),
            target: self.target,
            allocations: self.allocations,
            code_revisions: self.code_revisions,
            code_nodes: self.code_nodes,
        }
    }

    fn number(&mut self, value: u64) {
        self.write(&value.to_le_bytes());
    }

    fn bytes(&mut self, value: &[u8]) {
        self.number(value.len() as u64);
        self.write(value);
    }

    fn write(&mut self, bytes: &[u8]) {
        self.hasher.update(bytes);
        if let Some(material) = &mut self.material {
            material.extend_from_slice(bytes);
        }
    }

    fn allocation_ordinal(&mut self, allocation: AllocationIdentity) -> u64 {
        let next = self.allocations.len() as u64;
        *self.allocations.entry(allocation).or_insert(next)
    }
}

impl PreparedAllocationProjection {
    /// Complete selected root/graph/context/capture encoding, when retained with
    /// `OutputProjectionBuilder::new_exact`. These are the exact bytes hashed by
    /// `digest`, with local handles replaced by this output's correspondences.
    ///
    /// Clone the returned Arc to retain an exact key without copying its bytes.
    /// Equality describes this explicit selected output, not local Code identity
    /// or permission to coalesce/reuse a definition from another source owner.
    pub fn exact_material(&self) -> Option<&Arc<[u8]>> {
        self.material.as_ref()
    }

    pub fn code_reference(&self, reference: &crate::CodeReferenceKey) -> Option<OutputReference> {
        code_reference(&self.code_revisions, &self.code_nodes, reference)
    }

    pub fn target(&self) -> &FrozenTarget {
        &self.target
    }

    pub fn digest(&self) -> SemanticFingerprint {
        self.digest
    }

    /// Linkage follows the supplied selected-output body identity and ordinal.
    pub fn symbol(
        &self,
        source_name: &str,
        body_identity: SemanticFingerprint,
        body_ordinal: u64,
    ) -> String {
        format!("{source_name}${}_{body_ordinal}", body_identity.to_hex())
    }

    pub fn reference(&self, local: AllocationReferenceKey) -> Option<ExportedAllocationReference> {
        Some(ExportedAllocationReference {
            image: self.digest,
            ordinal: *self.allocations.get(&local.allocation)?,
            displacement: local.displacement,
        })
    }

    pub fn specialization_identity_bytes<E>(
        &self,
        specialization: NormalizedSpecialization<'_>,
        type_identity: impl FnMut(&TypeId) -> Result<Vec<u8>, E>,
        reference_identity: impl FnMut(&ReferenceValueKey) -> Result<OutputReference, E>,
    ) -> Result<Vec<u8>, ValueProjectionError<E>> {
        let value =
            self.value_identity_bytes(specialization.value, type_identity, reference_identity)?;
        let mut identity = b"jai-output-specialization-v1\0".to_vec();
        encode_specialization_slot(&mut identity, specialization.slot);
        encode_bytes(&mut identity, &value);
        Ok(identity)
    }

    /// Encode a selected value only against the output's sealed allocation
    /// assignment. Unlike graph hashing, persisted references include the image
    /// digest. No new ordinal can be assigned after sealing.
    pub fn value_identity_bytes<T, R, E>(
        &self,
        value: &NormalizedValueKey<T, R>,
        mut type_identity: impl FnMut(&T) -> Result<Vec<u8>, E>,
        mut reference_identity: impl FnMut(&R) -> Result<OutputReference, E>,
    ) -> Result<Vec<u8>, ValueProjectionError<E>> {
        if value.domain.target != *self.target.semantic() {
            return Err(ValueProjectionError::Target {
                expected: Box::new(*self.target.semantic()),
                actual: Box::new(value.domain.target),
            });
        }
        let prepared = value.try_map(
            |ty| type_identity(ty).map_err(ValueProjectionError::Type),
            |reference| reference_identity(reference).map_err(ValueProjectionError::Reference),
        )?;
        let mut identity = b"jai-output-value-v1\0".to_vec();
        identity.extend_from_slice(&self.target.fingerprint().0);
        encode_bytes(&mut identity, &prepared.ty);
        encode_storage(
            &mut identity,
            &prepared.storage,
            prepared
                .storage
                .references()
                .iter()
                .map(|reference| &reference.interpretation),
            Some(self.digest),
            |allocation| self.allocations.get(&allocation).copied().ok_or(allocation),
        )
        .map_err(ValueProjectionError::UnpreparedAllocation)?;
        Ok(identity)
    }
}

fn code_reference(
    revisions: &BTreeMap<jai_codetree::CodeRevisionIdentity, u64>,
    nodes: &BTreeMap<(jai_codetree::CodeRevisionIdentity, jai_codetree::CodeNodeId), u64>,
    reference: &crate::CodeReferenceKey,
) -> Option<OutputReference> {
    code_node_reference(
        revisions,
        nodes,
        reference.graph.primary(),
        reference.node,
        reference.kind,
    )
}

fn code_node_reference(
    revisions: &BTreeMap<jai_codetree::CodeRevisionIdentity, u64>,
    nodes: &BTreeMap<(jai_codetree::CodeRevisionIdentity, jai_codetree::CodeNodeId), u64>,
    revision: jai_codetree::CodeRevisionIdentity,
    node: jai_codetree::CodeNodeId,
    kind: crate::CodeReferenceKind,
) -> Option<OutputReference> {
    let mut identity = b"jai-output-code-reference-v1\0".to_vec();
    identity.extend_from_slice(&revisions.get(&revision)?.to_le_bytes());
    identity.extend_from_slice(&nodes.get(&(revision, node))?.to_le_bytes());
    identity.push(match kind {
        crate::CodeReferenceKind::Code => 0,
        crate::CodeReferenceKind::Node => 1,
    });
    Some(OutputReference::Code(identity.into_boxed_slice()))
}

fn encode_specialization_slot(output: &mut Vec<u8>, slot: ProcedureSpecializationSlot) {
    let (kind, slot) = match slot {
        ProcedureSpecializationSlot::Generic(slot) => (0, slot),
        ProcedureSpecializationSlot::Baked(slot) => (1, slot),
    };
    output.push(kind);
    encode_number(output, u64::from(slot));
}

fn encode_number(output: &mut Vec<u8>, value: u64) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn encode_bytes(output: &mut Vec<u8>, value: &[u8]) {
    encode_number(output, value.len() as u64);
    output.extend_from_slice(value);
}

fn encode_storage<'a, R, E>(
    output: &mut Vec<u8>,
    value: &StorageValueKey<R>,
    references: impl IntoIterator<Item = &'a OutputReference>,
    image: Option<SemanticFingerprint>,
    mut allocation_ordinal: impl FnMut(AllocationIdentity) -> Result<u64, E>,
) -> Result<(), E> {
    encode_number(output, value.references().len() as u64);
    for (reference, projected) in value.references().iter().zip(references) {
        encode_number(output, reference.width as u64);
        match projected {
            OutputReference::Null => output.push(5),
            OutputReference::Absolute(value) => {
                output.push(6);
                encode_bytes(output, &value.to_signed_bytes_le());
            },
            OutputReference::Allocation(reference) => {
                output.push(0);
                if let Some(image) = image {
                    output.extend_from_slice(&image.0);
                }
                encode_number(output, allocation_ordinal(reference.allocation)?);
                output.extend_from_slice(&reference.displacement.to_le_bytes());
                match reference.view_origin {
                    None => output.push(0),
                    Some(crate::ArrayViewOriginKey::Interval {
                        start,
                        element_size,
                        length,
                    }) => {
                        output.push(1);
                        output.extend_from_slice(&start.to_le_bytes());
                        encode_number(output, element_size);
                        encode_number(output, length);
                    },
                    Some(crate::ArrayViewOriginKey::OutsideParent) => output.push(2),
                }
            },
            OutputReference::NativeCallback { entry, callable } => {
                output.push(7);
                if let Some(image) = image {
                    output.extend_from_slice(&image.0);
                }
                encode_number(output, allocation_ordinal(*entry)?);
                encode_bytes(output, callable);
            },
            OutputReference::Procedure(identity)
            | OutputReference::ForeignProcedure(identity)
            | OutputReference::Code(identity)
            | OutputReference::TypeInfo(identity)
            | OutputReference::Type(identity)
            | OutputReference::AnyWitness(identity) => {
                output.push(match projected {
                    OutputReference::Procedure(_) => 1,
                    OutputReference::ForeignProcedure(_) => 2,
                    OutputReference::Code(_) => 3,
                    OutputReference::TypeInfo(_) => 4,
                    OutputReference::Type(_) => 8,
                    OutputReference::AnyWitness(_) => 9,
                    _ => unreachable!(),
                });
                encode_bytes(output, identity);
            },
        }
    }
    encode_number(output, value.runs().len() as u64);
    for run in value.runs() {
        match run {
            StorageKeyRun::Bytes(bytes) => {
                output.push(0);
                encode_bytes(output, bytes);
            },
            StorageKeyRun::Uninitialized(length) => {
                output.push(1);
                encode_number(output, *length as u64);
            },
            StorageKeyRun::Reference {
                group,
                source,
                length,
                initialized,
            } => {
                output.extend_from_slice(&[2, u8::from(*initialized)]);
                encode_number(output, *group as u64);
                encode_number(output, *source as u64);
                encode_number(output, *length as u64);
            },
        }
    }
    Ok(())
}
