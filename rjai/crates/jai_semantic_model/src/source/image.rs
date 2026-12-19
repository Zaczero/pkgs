//! The lowered declaration model and the sealed image that owns its stores.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Deref;
use std::sync::Arc;

use jai_base::{Diagnostic, TextRange};

use super::descriptors::SourceDeclarationOwner;
#[cfg(any(test, feature = "test-fixtures"))]
use super::store_owner::SemanticStoreOwner;
use super::store_owner::{SemanticSourceStores, SemanticStoreOwnerId, SemanticStoresImage};
use crate::{
    AggregateDef, AggregateId, AggregateKind, ConstId, ConstantEnvironment, ConstantOrigin,
    SemanticUniverseId, Type, TypeId,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SemanticDeclId(pub u32);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum SemanticDeclKind {
    Constant,
    Variable,
    Alias,
    Procedure,
    Aggregate(AggregateKind),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SemanticDeclaration {
    /// Issued source birth of an ABI-admitted aggregate descriptor.
    pub compiler_abi_birth: Option<crate::SourceNominalIdentity>,
    pub id: SemanticDeclId,
    pub owner: Option<SourceDeclarationOwner>,
    pub name: String,
    pub kind: SemanticDeclKind,
    pub span: TextRange,
    /// An established type. In a seed, `None` also covers types not yet
    /// established by the declaration's Header or initializer owner.
    pub ty: Option<TypeId>,
    /// An established value or a diagnosed error, never a pending initializer.
    pub value: Option<ConstId>,
    /// Source origin that `ty` and `value` cannot recover, currently an
    /// untyped string constant. Typed values and untyped numeric types need no
    /// override.
    pub constant_origin: Option<ConstantOrigin>,
}

/// Exact semantic identity of a compiler-installed type. Name is only the
/// lookup key inside this installed namespace.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InstalledTypeBinding {
    pub semantic: SemanticDeclId,
    pub type_id: TypeId,
}

/// Semantic facts for one source occurrence.
#[derive(Clone, Debug)]
pub struct SemanticSource {
    pub constant_environment: ConstantEnvironment,
    pub declarations: Vec<SemanticDeclaration>,
    pub compiler_installed_aggregates: jai_base::Revised<BTreeSet<AggregateId>>,
    pub installed_type_bindings: BTreeMap<String, InstalledTypeBinding>,
    /// Raw constant evaluation can exhaust the stack before sema reaches its guard.
    pub diagnostics: Option<Diagnostic>,
}

#[cfg(any(test, feature = "test-fixtures"))]
/// Semantic facts bound to their one live store authority.
///
/// The projection and owner cannot be replaced independently. Mutable source
/// facts are edited through [`Self::edit`]; store access comes from the same
/// owner through read/write leases.
#[derive(Clone)]
pub struct LiveSemanticSource {
    source: Arc<jai_base::Revised<SemanticSource>>,
    owner: SemanticStoreOwner,
    code_owner: Option<jai_codetree::CodeSemanticOwner>,
    target: crate::TargetSpec,
    access_origin: Option<crate::MemberAccessOrigin>,
}

#[cfg(any(test, feature = "test-fixtures"))]
impl std::fmt::Debug for LiveSemanticSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LiveSemanticSource")
            .field("owner", &self.owner.owner_id())
            .field("universe", &self.owner.universe_id())
            .field("revision", &self.revision())
            .field("code_owner", &self.code_owner)
            .field("declaration_count", &self.source.declarations.len())
            .field(
                "installed_type_binding_count",
                &self.source.installed_type_bindings.len(),
            )
            .field(
                "has_constant_diagnostic",
                &self.source.diagnostics.is_some(),
            )
            .finish()
    }
}

/// A self-contained immutable capture of source facts and their store values.
///
/// Its backing is private and has no mutable accessor.
///
/// ```compile_fail
/// # use jai_semantic_model::{SemanticSource, SemanticSourceImage, SemanticSourceStores};
/// fn pair_independent_stores(source: SemanticSource, stores: SemanticSourceStores) {
///     let _ = SemanticSourceImage::new(source, stores);
/// }
/// ```
///
/// ```compile_fail
/// # use jai_semantic_model::SemanticSourceImage;
/// fn mutate_image(image: &mut SemanticSourceImage) {
///     image.stores().types.intern(jai_semantic_model::Type::Error);
/// }
/// ```
#[derive(Clone)]
pub struct SemanticSourceImage {
    source: Arc<jai_base::Revised<SemanticSource>>,
    stores: Arc<SemanticStoresImage>,
    code_owner: Option<jai_codetree::CodeSemanticOwner>,
    target: crate::TargetSpec,
    access_origin: Option<crate::MemberAccessOrigin>,
}

impl std::fmt::Debug for SemanticSourceImage {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SemanticSourceImage")
            .field("owner", &self.owner_id())
            .field("universe", &self.universe_id())
            .field("source_revision", &self.source_revision())
            .field("store_revision", &self.store_revision())
            .field("code_owner", &self.code_owner)
            .field("declaration_count", &self.source.declarations.len())
            .field(
                "installed_type_binding_count",
                &self.source.installed_type_bindings.len(),
            )
            .field(
                "has_constant_diagnostic",
                &self.source.diagnostics.is_some(),
            )
            .field("stores", self.stores.stores())
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SemanticSourceImageError {
    #[error("{0}")]
    Invalid(String),
    #[error("type {} references aggregate definition {} while it is still constructing", .type_id.0, .aggregate_id.0)]
    ConstructingAggregateType {
        type_id: TypeId,
        aggregate_id: AggregateId,
        /// Other unfinished definitions reachable in the same capture.
        additional: Vec<(TypeId, AggregateId)>,
    },
}

#[cfg(any(test, feature = "test-fixtures"))]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SemanticSourceOwnershipError {
    #[error("semantic source image belongs to a different store owner")]
    DifferentStoreOwner,
    #[error("semantic source image belongs to a different live source")]
    DifferentSource,
    #[error("semantic source image is invalid: {0}")]
    InvalidImage(SemanticSourceImageError),
}

#[cfg(any(test, feature = "test-fixtures"))]
pub(crate) fn empty_source() -> SemanticSource {
    SemanticSource {
        constant_environment: ConstantEnvironment::new(),
        declarations: Vec::new(),
        compiler_installed_aggregates: jai_base::Revised::new(BTreeSet::new()),
        installed_type_bindings: BTreeMap::new(),
        diagnostics: None,
    }
}

#[cfg(any(test, feature = "test-fixtures"))]
impl LiveSemanticSource {
    pub(crate) fn from_lowered(
        source: SemanticSource,
        owner: SemanticStoreOwner,
        code_owner: Option<jai_codetree::CodeSemanticOwner>,
        target: crate::TargetSpec,
        access_origin: Option<crate::MemberAccessOrigin>,
    ) -> Self {
        Self {
            source: Arc::new(jai_base::Revised::new(source)),
            owner,
            code_owner,
            target,
            access_origin,
        }
    }

    /// Create an empty projection with this source's store and code authority.
    ///
    /// The new projection shares the store owner but none of this projection's
    /// declaration, constant-environment, or diagnostic facts.
    pub fn empty_projection(&self) -> Self {
        Self::from_lowered(
            empty_source(),
            self.owner.clone(),
            self.code_owner,
            self.target,
            self.access_origin,
        )
    }

    pub fn owner(&self) -> &SemanticStoreOwner {
        &self.owner
    }

    pub fn code_owner(&self) -> Option<jai_codetree::CodeSemanticOwner> {
        self.code_owner
    }

    /// Semantic target selected when this source was lowered.
    pub fn target(&self) -> &crate::TargetSpec {
        &self.target
    }

    /// Lexical visibility retained from the actual source admission.
    pub fn access_origin(&self) -> Option<crate::MemberAccessOrigin> {
        self.access_origin
    }

    pub fn revision(&self) -> u64 {
        self.source.revision()
    }

    pub fn edit(&mut self) -> &mut SemanticSource {
        Arc::make_mut(&mut self.source).edit()
    }

    pub fn snapshot(&self) -> Result<SemanticSourceImage, SemanticSourceOwnershipError> {
        self.verified_image(self.owner.snapshot())
    }

    fn verified_image(
        &self,
        stores: SemanticStoresImage,
    ) -> Result<SemanticSourceImage, SemanticSourceOwnershipError> {
        let image = SemanticSourceImage {
            source: Arc::clone(&self.source),
            stores: Arc::new(stores),
            code_owner: self.code_owner,
            target: self.target,
            access_origin: self.access_origin,
        };
        image
            .verify()
            .map_err(SemanticSourceOwnershipError::InvalidImage)?;
        Ok(image)
    }

    pub fn verify(&self) -> Result<(), SemanticSourceImageError> {
        let stores = self.owner.read();
        verify_source(&self.source, &stores)
    }

    /// Admit the records named by this source, including available members of
    /// reached aggregates and canonical primitives used by the target ABI. A
    /// constructing aggregate in a different source is not an input. An actual
    /// dependency on unfinished storage still refuses the capture.
    pub fn capture_initial_provider(
        &self,
    ) -> Result<SemanticSourceImage, SemanticSourceOwnershipError> {
        self.capture_provider(None, [], [])
    }

    /// Capture this provider generation from the same source's prior image
    /// and the semantic roots published by the provider. Unrelated live-store
    /// additions do not become inputs, and the candidate is verified before
    /// the caller can install it.
    pub fn capture_provider_successor(
        &self,
        predecessor: &SemanticSourceImage,
        extra_types: impl IntoIterator<Item = TypeId>,
        extra_values: impl IntoIterator<Item = ConstId>,
    ) -> Result<SemanticSourceImage, SemanticSourceOwnershipError> {
        if predecessor.code_owner != self.code_owner
            || predecessor.target != self.target
            || predecessor.access_origin != self.access_origin
        {
            return Err(SemanticSourceOwnershipError::DifferentSource);
        }
        self.capture_provider(Some(&predecessor.stores), extra_types, extra_values)
    }

    fn capture_provider(
        &self,
        previous: Option<&SemanticStoresImage>,
        extra_types: impl IntoIterator<Item = TypeId>,
        extra_values: impl IntoIterator<Item = ConstId>,
    ) -> Result<SemanticSourceImage, SemanticSourceOwnershipError> {
        let stores = self
            .owner
            .provider_image(previous, &self.source, extra_types, extra_values)
            .map_err(SemanticSourceOwnershipError::InvalidImage)?;
        self.verified_image(stores)
    }
}

#[cfg(any(test, feature = "test-fixtures"))]
impl Deref for LiveSemanticSource {
    type Target = SemanticSource;

    fn deref(&self) -> &Self::Target {
        &self.source
    }
}

impl SemanticSourceImage {
    /// Whether both handles retain the same source and store image allocations.
    ///
    /// Equal revisions alone do not authenticate the original selected records.
    pub fn same_selection(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.source, &other.source)
            && self.same_store_selection(other)
            && self.code_owner == other.code_owner
            && self.target == other.target
            && self.access_origin == other.access_origin
    }

    #[cfg(any(test, feature = "test-fixtures"))]
    /// Create an empty producer projection with this image's source authority.
    ///
    /// The supplied store owner must be the owner that issued this image. The
    /// projection shares that authority without inheriting checked source facts.
    pub fn empty_projection(
        &self,
        owner: &SemanticStoreOwner,
    ) -> Result<LiveSemanticSource, SemanticSourceOwnershipError> {
        if !owner.matches_image(&self.stores) {
            return Err(SemanticSourceOwnershipError::DifferentStoreOwner);
        }
        Ok(LiveSemanticSource::from_lowered(
            empty_source(),
            owner.clone(),
            self.code_owner,
            self.target,
            self.access_origin,
        ))
    }

    pub fn source(&self) -> &SemanticSource {
        &self.source
    }

    pub fn stores(&self) -> &SemanticStoresImage {
        &self.stores
    }

    pub fn stores_arc(&self) -> Arc<SemanticStoresImage> {
        Arc::clone(&self.stores)
    }

    /// Compare exact store backing.
    pub fn same_store_selection(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.stores, &other.stores)
    }

    pub fn image_records(&self) -> super::SemanticImageRecords<'_> {
        self.stores.image_records()
    }

    pub fn owner_id(&self) -> SemanticStoreOwnerId {
        self.stores.owner_id()
    }

    pub fn universe_id(&self) -> SemanticUniverseId {
        self.stores.universe_id()
    }

    pub fn store_revision(&self) -> u64 {
        self.stores.revision()
    }

    pub fn source_revision(&self) -> u64 {
        self.source.revision()
    }

    pub fn code_owner(&self) -> Option<jai_codetree::CodeSemanticOwner> {
        self.code_owner
    }

    /// Semantic target authenticated with the captured source and store.
    pub fn target(&self) -> &crate::TargetSpec {
        &self.target
    }

    /// Immutable lexical visibility selected with this source image.
    pub fn access_origin(&self) -> Option<crate::MemberAccessOrigin> {
        self.access_origin
    }

    pub fn verify(&self) -> Result<(), SemanticSourceImageError> {
        verify_source(&self.source, self.stores.stores())
    }

    #[cfg(any(test, feature = "test-fixtures"))]
    /// Adopt a remapped declaration-owner projection only into the live store
    /// authority from which this image was captured. This is for provider-header
    /// HIR adoption; ordinary callers cannot pair an arbitrary projection with
    /// stores.
    pub fn adopt_declaration_owners(
        &self,
        owner: &SemanticStoreOwner,
        owner_map: &BTreeMap<SourceDeclarationOwner, Option<SourceDeclarationOwner>>,
        code_owner: jai_codetree::CodeSemanticOwner,
    ) -> Result<LiveSemanticSource, SemanticSourceOwnershipError> {
        if !owner.matches_image(&self.stores) {
            return Err(SemanticSourceOwnershipError::DifferentStoreOwner);
        }
        if let Some(previous) = self.code_owner {
            use jai_base::SourceOwnerIdentity::{Instance, Template};
            match (previous.source, code_owner.source) {
                (Instance(_), Instance(_)) => {},
                (Template(previous), Template(selected)) if previous == selected => {},
                _ => return Err(SemanticSourceOwnershipError::DifferentSource),
            }
        }
        let mut source = self.source.as_ref().clone().into_inner();
        for declaration in &mut source.declarations {
            if let Some(source_owner) = declaration.owner
                && let Some(mapped) = owner_map.get(&source_owner)
            {
                declaration.owner = *mapped;
            }
        }
        Ok(LiveSemanticSource::from_lowered(
            source,
            owner.clone(),
            Some(code_owner),
            self.target,
            self.access_origin,
        ))
    }

    /// Resolve a source declaration to the aggregate definition carried by
    /// that declaration's type. The declaration ID is the association; its
    /// presentation name is deliberately not consulted.
    pub fn aggregate_for_declaration(
        &self,
        declaration: SemanticDeclId,
    ) -> Option<Arc<AggregateDef>> {
        let declaration = self.source.declarations.get(declaration.0 as usize)?;
        let type_id = declaration.ty?;
        let records = self.image_records();
        let type_record = records.type_record(type_id)?;
        let Type::Aggregate { definition, .. } = type_record.as_ref() else {
            return None;
        };
        records.aggregate_record(*definition)
    }
}

#[cfg(test)]
#[path = "image/initial_provider_tests.rs"]
mod initial_provider_tests;

#[cfg(test)]
mod source_metadata_tests {
    use super::*;

    #[test]
    fn captured_template_metadata_survives_projection_and_refuses_implicit_instantiation() {
        let owner = SemanticStoreOwner::new();
        let template =
            jai_base::TemplateSourceOwnerIssuer.issue(jai_base::UnitFingerprint([0x71; 32]));
        let target = crate::TargetSpec::of(crate::Target::Wasm64);
        let code_owner = jai_codetree::CodeSemanticOwner {
            source: jai_base::SourceOwnerIdentity::Template(template),
            file: jai_base::FileId(71),
            revision: jai_base::SourceRevision(1),
        };
        let source = crate::test_fixtures::source_projection(&owner, Some(code_owner), target);
        let captured = source.snapshot().unwrap();
        let expected_origin = Some(crate::MemberAccessOrigin::Template(template));
        assert_eq!(source.access_origin(), expected_origin);
        assert_eq!(captured.access_origin(), expected_origin);
        assert_eq!(captured.target(), &target);
        let empty = captured.empty_projection(&owner).unwrap();
        assert_eq!(empty.access_origin(), expected_origin);
        assert_eq!(empty.target(), &target);
        let instantiated_owner = jai_codetree::CodeSemanticOwner {
            source: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                unit: jai_base::UnitId(71),
                instance: jai_base::UnitInstanceFingerprint([0x73; 32]),
            }),
            ..code_owner
        };
        assert!(matches!(
            captured.adopt_declaration_owners(&owner, &BTreeMap::new(), instantiated_owner),
            Err(SemanticSourceOwnershipError::DifferentSource),
        ));
        assert_eq!(captured.code_owner(), Some(code_owner));
    }
}

impl Deref for SemanticSourceImage {
    type Target = SemanticSource;

    fn deref(&self) -> &Self::Target {
        &self.source
    }
}

fn verify_source(
    source: &SemanticSource,
    stores: &SemanticSourceStores,
) -> Result<(), SemanticSourceImageError> {
    let types = &stores.types;
    let constants = &stores.constants;
    let aggregates = &stores.aggregates;
    for (type_id, ty) in types.iter() {
        if let Type::Aggregate { definition, .. } = ty
            && aggregates.get(*definition).is_some_and(|aggregate| {
                matches!(
                    aggregate.instance_state(),
                    Some(crate::AggregateInstanceState::Constructing(_))
                )
            })
        {
            return Err(SemanticSourceImageError::ConstructingAggregateType {
                type_id,
                aggregate_id: *definition,
                additional: Vec::new(),
            });
        }
    }
    types
        .verify_with_aggregates(Some(aggregates))
        .map_err(SemanticSourceImageError::Invalid)?;
    constants
        .verify()
        .map_err(SemanticSourceImageError::Invalid)?;
    source
        .constant_environment
        .verify(constants)
        .map_err(SemanticSourceImageError::Invalid)?;
    aggregates
        .verify()
        .map_err(SemanticSourceImageError::Invalid)?;
    for (index, declaration) in source.declarations.iter().enumerate() {
        if declaration.id.0 as usize != index {
            return Err(SemanticSourceImageError::Invalid(format!(
                "semantic declaration at index {index} has id {}",
                declaration.id.0
            )));
        }
        if let Some(type_id) = declaration.ty
            && types.get(type_id).is_none()
        {
            return Err(SemanticSourceImageError::Invalid(format!(
                "semantic source references missing type {type_id:?}"
            )));
        }
        if let Some(constant) = declaration.value
            && constant.interned_index().is_some()
            && constants.get(constant).is_none()
        {
            return Err(SemanticSourceImageError::Invalid(format!(
                "semantic source references missing constant {constant}"
            )));
        }
    }
    for (name, binding) in &source.installed_type_bindings {
        if types.get(binding.type_id).is_none() {
            return Err(SemanticSourceImageError::Invalid(format!(
                "installed type binding {name} references missing type {:?}",
                binding.type_id
            )));
        }
        if source
            .declarations
            .get(binding.semantic.0 as usize)
            .is_none()
        {
            return Err(SemanticSourceImageError::Invalid(format!(
                "installed type binding {name} references missing declaration {}",
                binding.semantic.0
            )));
        }
    }
    for aggregate in source.compiler_installed_aggregates.iter() {
        if aggregates.get(*aggregate).is_none() {
            return Err(SemanticSourceImageError::Invalid(format!(
                "compiler-installed aggregate set references missing aggregate {}",
                aggregate.0
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_projection_shares_authority_without_copying_source_facts() {
        let owner = SemanticStoreOwner::new();
        let source = SemanticSource {
            constant_environment: ConstantEnvironment::new(),
            declarations: vec![SemanticDeclaration {
                compiler_abi_birth: None,
                id: SemanticDeclId(0),
                owner: None,
                name: "original".into(),
                kind: SemanticDeclKind::Variable,
                span: TextRange::new(0, 0),
                ty: None,
                value: None,
                constant_origin: None,
            }],
            compiler_installed_aggregates: jai_base::Revised::new(BTreeSet::new()),
            installed_type_bindings: BTreeMap::new(),
            diagnostics: None,
        };
        let original = LiveSemanticSource::from_lowered(
            source,
            owner,
            None,
            crate::TargetSpec::linux_x86_64(),
            None,
        );
        let mut empty = original.empty_projection();
        let image = original.snapshot().unwrap();
        let from_image = image.empty_projection(original.owner()).unwrap();
        assert_eq!(from_image.owner().owner_id(), original.owner().owner_id());
        assert_eq!(from_image.code_owner(), original.code_owner());
        assert!(from_image.declarations.is_empty());
        assert!(matches!(
            image.empty_projection(&SemanticStoreOwner::new()),
            Err(SemanticSourceOwnershipError::DifferentStoreOwner)
        ));

        assert_eq!(empty.owner().owner_id(), original.owner().owner_id());
        assert_eq!(empty.code_owner(), original.code_owner());
        assert!(empty.declarations.is_empty());
        empty
            .edit()
            .declarations
            .push(original.declarations[0].clone());
        assert_eq!(original.declarations.len(), 1);
        assert_eq!(empty.declarations.len(), 1);
        empty.edit().declarations.clear();
        assert_eq!(original.declarations.len(), 1);
    }

    #[test]
    fn live_source_snapshot_refuses_a_named_constant_without_its_record() {
        let owner = SemanticStoreOwner::new();
        let mut source = crate::test_fixtures::source_projection(
            &owner,
            None,
            crate::TargetSpec::linux_x86_64(),
        );
        let missing = ConstId::Interned(u32::MAX);
        source
            .edit()
            .constant_environment
            .insert("selected", missing);

        let error = source.snapshot().unwrap_err();
        assert_eq!(
            error,
            SemanticSourceOwnershipError::InvalidImage(SemanticSourceImageError::Invalid(format!(
                "constant environment entry selected references missing constant {missing}"
            )))
        );
    }

    #[test]
    fn live_source_snapshot_refuses_types_without_their_aggregate_definitions() {
        let owner = SemanticStoreOwner::new();
        let type_id = owner.types_mut().intern(Type::Aggregate {
            definition: AggregateId(u32::MAX),
            arguments: Vec::new(),
        });
        let source = SemanticSource {
            constant_environment: ConstantEnvironment::new(),
            declarations: vec![SemanticDeclaration {
                compiler_abi_birth: None,
                id: SemanticDeclId(0),
                owner: None,
                name: "Dangling".into(),
                kind: SemanticDeclKind::Alias,
                span: TextRange::new(0, 0),
                ty: Some(type_id),
                value: None,
                constant_origin: None,
            }],
            compiler_installed_aggregates: jai_base::Revised::new(BTreeSet::new()),
            installed_type_bindings: BTreeMap::new(),
            diagnostics: None,
        };
        let source = LiveSemanticSource::from_lowered(
            source,
            owner,
            None,
            crate::TargetSpec::linux_x86_64(),
            None,
        );

        let expected = SemanticSourceImageError::Invalid(format!(
            "type {} references missing aggregate definition {}",
            type_id.0,
            u32::MAX
        ));
        assert_eq!(source.verify(), Err(expected.clone()));
        assert!(matches!(
            source.snapshot(),
            Err(SemanticSourceOwnershipError::InvalidImage(
                SemanticSourceImageError::Invalid(message)
            ))
                if message == expected.to_string()
        ));
    }

    #[test]
    fn live_source_snapshot_refuses_types_whose_aggregate_is_still_constructing() {
        let owner = SemanticStoreOwner::new();
        let template = owner.declare_aggregate(crate::AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Box".into(),
            source_fingerprint: 83,
        });
        {
            let mut aggregates = owner.aggregates_mut();
            aggregates
                .set_source(
                    template,
                    crate::AggregateSourceId::new(83, TextRange::new(0, 8)),
                )
                .unwrap();
            let definition = aggregates.get_mut(template).expect("Box template");
            definition.set_template_fields(crate::MemberProductBuilder::new().finish());
            definition.set_associated_declarations(crate::MemberProductBuilder::new().finish());
            definition.interface_requirements = crate::InterfaceMemberPublication::Complete(
                crate::MemberProductBuilder::new().finish(),
            );
            definition.parameters.push(crate::GenericParameter {
                name: "T".into(),
                origin: crate::GenericParameterOrigin::Named,
                ty: None,
                restriction: None,
                compile_time: false,
                identity: None,
                default: crate::GenericParameterDefault::Absent,
            });
        }
        let scalar = owner.intern_type(Type::Primitive(crate::PrimitiveType::S32));
        let arguments = [crate::AggregateArgument::Type(scalar)];
        let substitution = {
            let stores = owner.read();
            stores
                .aggregates
                .substitution_from_arguments(template, &arguments, &stores.types)
                .expect("Box instance substitution")
        };
        let mut source = LiveSemanticSource::from_lowered(
            SemanticSource {
                constant_environment: ConstantEnvironment::new(),
                declarations: Vec::new(),
                compiler_installed_aggregates: jai_base::Revised::new(BTreeSet::new()),
                installed_type_bindings: BTreeMap::new(),
                diagnostics: None,
            },
            owner.clone(),
            None,
            crate::TargetSpec::linux_x86_64(),
            None,
        );
        let predecessor = source.snapshot().expect("complete provider predecessor");
        let reservation = owner
            .reserve_instance_with_context(
                template,
                &arguments,
                crate::AggregateConstructionContext::context_free(substitution),
            )
            .expect("reserve Box instance");
        let crate::AggregateNominalRequest::Reserved(reservation) = reservation else {
            panic!("first Box instance request owns its reservation");
        };
        let aggregate_id = reservation.id();
        let type_id = owner.types_mut().intern(Type::Aggregate {
            definition: aggregate_id,
            arguments: arguments.to_vec(),
        });
        let value = owner
            .construction()
            .intern_constant(crate::ConstantValue::Integer(37.into()));
        source.edit().constant_environment.insert("selected", value);
        let initial = source
            .capture_initial_provider()
            .expect("provider issuance is independent of unrelated reservations");
        assert!(initial.image_records().constant_record(value).is_some());
        assert!(initial.image_records().type_record(type_id).is_none());
        assert!(
            initial
                .image_records()
                .aggregate_record(aggregate_id)
                .is_none()
        );
        let primitive = owner.intern_type(Type::Primitive(crate::PrimitiveType::F64));
        assert!(Arc::ptr_eq(
            &initial.image_records().type_record(primitive).unwrap(),
            &owner.types().get_shared(primitive).unwrap()
        ));
        let projected = source
            .capture_provider_successor(&predecessor, [], [])
            .expect("an unrelated reservation is not an input to provider completion");
        assert!(predecessor.image_records().constant_record(value).is_none());
        assert!(projected.image_records().constant_record(value).is_some());
        assert!(projected.image_records().type_record(type_id).is_none());
        assert!(
            projected
                .image_records()
                .aggregate_record(aggregate_id)
                .is_none()
        );

        let pointer = owner.intern_type(Type::Pointer {
            pointee: type_id,
            typed: true,
        });
        source.edit().declarations.push(SemanticDeclaration {
            compiler_abi_birth: None,
            id: SemanticDeclId(0),
            owner: None,
            name: "box".into(),
            kind: SemanticDeclKind::Variable,
            span: TextRange::new(0, 3),
            ty: Some(pointer),
            value: None,
            constant_origin: None,
        });

        let expected = SemanticSourceImageError::ConstructingAggregateType {
            type_id,
            aggregate_id,
            additional: Vec::new(),
        };
        assert_eq!(
            source.capture_initial_provider().unwrap_err(),
            SemanticSourceOwnershipError::InvalidImage(expected.clone())
        );
        assert_eq!(
            source
                .capture_provider_successor(&projected, [], [])
                .unwrap_err(),
            SemanticSourceOwnershipError::InvalidImage(expected.clone())
        );
        let wide = owner.intern_type(Type::Primitive(crate::PrimitiveType::U64));
        let wide_arguments = [crate::AggregateArgument::Type(wide)];
        let substitution = {
            let stores = owner.read();
            stores
                .aggregates
                .substitution_from_arguments(template, &wide_arguments, &stores.types)
                .unwrap()
        };
        let crate::AggregateNominalRequest::Reserved(second) = owner
            .reserve_instance_with_context(
                template,
                &wide_arguments,
                crate::AggregateConstructionContext::context_free(substitution),
            )
            .unwrap()
        else {
            panic!("distinct instance needs its own reservation")
        };
        let second_type = owner.intern_type(Type::Aggregate {
            definition: second.id(),
            arguments: wide_arguments.to_vec(),
        });
        assert_eq!(
            source
                .capture_provider_successor(&projected, [second_type], [])
                .unwrap_err(),
            SemanticSourceOwnershipError::InvalidImage(
                SemanticSourceImageError::ConstructingAggregateType {
                    type_id,
                    aggregate_id,
                    additional: vec![(second_type, second.id())],
                }
            )
        );
        assert_eq!(source.verify(), Err(expected.clone()));
        assert_eq!(
            source.snapshot().unwrap_err(),
            SemanticSourceOwnershipError::InvalidImage(expected)
        );
    }
}

#[cfg(test)]
mod capture_tests;
