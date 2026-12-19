use std::collections::BTreeMap;

use crate::{ConstId, PublishedTypeInfoGraph, SemanticStoreOwnerId, SubstitutionValue, TypeId};

/// Process-local identity of one original capture product.
///
/// This token retains no product owner or execution authority. Only the
/// issuing world's capture service can associate it with a selected product.
#[derive(Clone)]
pub struct CodeCaptureIssuer {
    identity: std::sync::Arc<()>,
    universe: crate::SemanticUniverseId,
    source: jai_codetree::CodeSemanticOwner,
    owner: jai_codetree::CodeTreeOwnerId,
    version: jai_codetree::CodeTreeVersion,
}

impl CodeCaptureIssuer {
    /// Create a distinct reference for a reserved graph revision. The owning
    /// service must still authenticate and register the actual capture claim.
    pub fn new(
        universe: crate::SemanticUniverseId,
        source: jai_codetree::CodeSemanticOwner,
        owner: jai_codetree::CodeTreeOwnerId,
        version: jai_codetree::CodeTreeVersion,
    ) -> Self {
        Self {
            identity: std::sync::Arc::new(()),
            universe,
            source,
            owner,
            version,
        }
    }

    pub fn universe(&self) -> crate::SemanticUniverseId {
        self.universe
    }

    pub fn source(&self) -> jai_codetree::CodeSemanticOwner {
        self.source
    }

    pub fn owner(&self) -> jai_codetree::CodeTreeOwnerId {
        self.owner
    }

    pub fn version(&self) -> jai_codetree::CodeTreeVersion {
        self.version
    }
}

impl std::fmt::Debug for CodeCaptureIssuer {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("CodeCaptureIssuer(<opaque>)")
    }
}

impl PartialEq for CodeCaptureIssuer {
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.identity, &other.identity)
    }
}

impl Eq for CodeCaptureIssuer {}

impl PartialOrd for CodeCaptureIssuer {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for CodeCaptureIssuer {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        std::sync::Arc::as_ptr(&self.identity).cmp(&std::sync::Arc::as_ptr(&other.identity))
    }
}

/// Code retains its original checked semantic bindings independently
/// of text. The published graph carries this immutable environment with its pins.
#[derive(Clone, Debug)]
pub struct CodeCaptureBindings {
    pub owner: jai_codetree::CodeSemanticOwner,
    pub store_owner: SemanticStoreOwnerId,
    /// Actual source-issued declarations named by this original graph's syntax.
    /// A private retained node origin qualifies these selectors on recapture.
    pub name_bindings: BTreeMap<jai_codetree::CodeNodeId, crate::LogicalDeclarationIdentity>,
    /// Source-issued declarations remain independent of both the lexical
    /// syntax owner and the selected value store.
    pub values: BTreeMap<crate::LogicalDeclarationIdentity, SubstitutionValue>,
    pub declaration_types: BTreeMap<crate::LogicalDeclarationIdentity, TypeId>,
    pub published_type_infos: BTreeMap<crate::TypeInfoId, PublishedTypeInfoGraph>,
}

impl CodeCaptureBindings {
    /// Compare lexical/value inputs before a graph's identifier projection is
    /// attached. Complete environment equality also compares `name_bindings`.
    pub fn same_capture_inputs(&self, other: &Self) -> bool {
        self.owner == other.owner
            && self.store_owner == other.store_owner
            && self.values == other.values
            && self.declaration_types == other.declaration_types
    }

    pub fn compatible_published_inputs(&self, other: &Self) -> bool {
        self.published_type_infos.len() == other.published_type_infos.len()
            && self.published_type_infos.iter().all(|(root, graph)| {
                other.published_type_infos.get(root).is_some_and(|other| {
                    graph.compatible_for_reuse(other).is_ok()
                        && other.compatible_for_reuse(graph).is_ok()
                })
            })
    }
}

impl PartialEq for CodeCaptureBindings {
    fn eq(&self, other: &Self) -> bool {
        self.same_capture_inputs(other)
            && self.name_bindings == other.name_bindings
            && self.compatible_published_inputs(other)
    }
}

impl Eq for CodeCaptureBindings {}

impl jai_codetree::CodeCaptureEnvironment for CodeCaptureBindings {
    fn capture_data(&self) -> &dyn std::any::Any {
        self
    }

    fn equivalent(&self, other: &dyn jai_codetree::CodeCaptureEnvironment) -> bool {
        other.lexical_source().is_none()
            && other.capture_issuer().is_none()
            && other
                .capture_data()
                .downcast_ref::<Self>()
                .is_some_and(|other| self == other)
    }

    fn visit_types(&self, visit: &mut dyn FnMut(TypeId)) {
        for ty in self.declaration_types.values() {
            visit(*ty);
        }
        for value in self.values.values() {
            match value {
                SubstitutionValue::Type(ty) => visit(*ty),
                SubstitutionValue::Value(value) => {
                    for ty in value.local_types() {
                        visit(ty);
                    }
                },
            }
        }
    }

    fn visit_constants(&self, visit: &mut dyn FnMut(ConstId)) {
        for value in self.values.values() {
            if let Some(constant) = value.constant() {
                visit(constant);
            }
        }
    }
}
