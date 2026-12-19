mod generation;
mod owner;
mod record;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock};

pub use generation::TypeInfoApplications;
pub use owner::{
    TypeInfoByOwner, TypeInfoCellResolver, TypeInfoOwnerView, TypeInfoRead, TypeInfoStoreGuard,
};
pub use record::{
    TYPE_INFO_FLAG_ENUM_NAMES, TYPE_INFO_RECORD_NAMES, TYPE_INFO_STRUCT_MEMBER_RECORD_NAME,
    TYPE_INFO_TAGGED_UNION_BINDING_RECORD_NAME, TypeInfo, TypeInfoArrayKind, TypeInfoConstant,
    TypeInfoConstantStorageEntry, TypeInfoData, TypeInfoId, TypeInfoKind, TypeInfoMember,
    TypeInfoSource,
};

use crate::{
    AggregateInstanceKey, AggregateKey, AggregateMemberId, AggregateMemberSource,
    ExecutableProviderDeclaration, LayoutError, MetadataOwnerId, SemanticDataProjection,
    SemanticInputError, SemanticInputReceipt, TargetSpec, TypeId,
};

/// Which descriptive member Shape an unapplied constructor supplies to reflection.
/// The absence of this classification does not turn a pending concrete type
/// into a constructor or authorize using a nominal shell as member evidence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TypeInfoConstructorShape {
    Struct,
    Enum,
}

impl crate::AggregateDef {
    pub fn type_info_constructor_shape(&self) -> Option<TypeInfoConstructorShape> {
        if !self.is_unapplied_constructor() {
            return None;
        }
        match self.key.kind {
            crate::AggregateKind::Struct | crate::AggregateKind::Union => {
                Some(TypeInfoConstructorShape::Struct)
            },
            crate::AggregateKind::Enum | crate::AggregateKind::EnumFlags => {
                Some(TypeInfoConstructorShape::Enum)
            },
            crate::AggregateKind::Interface => None,
        }
    }
}

#[derive(Debug)]
pub struct TypeInfoStoreIdentity;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TypeInfoError {
    /// Reflection generation stopped before exhausting the compiler stack.
    StackExhausted,
    DifferentSourceOwner {
        expected: crate::SemanticStoreOwnerId,
        actual: crate::SemanticStoreOwnerId,
    },
    MissingType(TypeId),
    MissingAggregate(String),
    /// A flag actually emitted by this descriptor needs its Preload declaration.
    MissingFlagSchema {
        declaration: &'static str,
        nested: Option<&'static str>,
    },
    MissingSelectedAssociatedDeclaration(Box<MissingTypeInfoAssociatedDeclaration>),
    AssociatedConstantStorage(Box<TypeInfoAssociatedStorageError>),
    MissingEnumValue(String),
    Layout(LayoutError),
    InvalidatedInputs(SemanticInputError),
    UnsupportedType(String),
    MissingRecord(TypeInfoId),
    NonCanonicalId {
        expected: TypeInfoId,
        actual: TypeInfoId,
    },
    InvalidAlignment {
        id: TypeInfoId,
        align: u64,
    },
    MissingReference {
        id: TypeInfoId,
        reference: TypeInfoId,
    },
}

/// Retained context for a failed reflection demand.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MissingTypeInfoAssociatedDeclaration {
    pub aggregate_type: TypeId,
    pub aggregate: crate::AggregateId,
    pub member: AggregateMemberId,
    pub demand: TypeInfoAssociatedDeclarationDemand,
    pub source: AggregateMemberSource,
    pub instance: Option<AggregateInstanceKey>,
}

/// Retained context for a failed reflection demand.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypeInfoAssociatedStorageError {
    pub source: crate::AggregateMemberSourceSite,
    pub member: AggregateMemberId,
    pub name: String,
    pub reason: String,
}

impl std::fmt::Display for TypeInfoError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StackExhausted => formatter.write_str("compiler stack exhausted"),
            Self::DifferentSourceOwner { .. } => {
                formatter.write_str("type information belongs to a different source owner")
            },
            Self::MissingType(_) => formatter.write_str("the selected type information is missing"),
            Self::MissingAggregate(name) => write!(formatter, "aggregate `{name}` is missing"),
            Self::MissingFlagSchema {
                declaration,
                nested: Some(nested),
            } => write!(formatter, "aggregate `{declaration}.{nested}` is missing"),
            Self::MissingFlagSchema {
                declaration,
                nested: None,
            } => write!(formatter, "aggregate `{declaration}` is missing"),
            Self::MissingSelectedAssociatedDeclaration(_) => {
                formatter.write_str("an associated declaration has no selected producer")
            },
            Self::AssociatedConstantStorage(error) => write!(
                formatter,
                "associated constant `{}` storage failed: {}",
                error.name, error.reason
            ),
            Self::MissingEnumValue(name) => write!(formatter, "enum value `{name}` is missing"),
            Self::Layout(error) => formatter.write_str(&error.message()),
            Self::InvalidatedInputs(error) => {
                write!(formatter, "selected inputs were invalidated: {error}")
            },
            Self::UnsupportedType(message) => formatter.write_str(message),
            Self::MissingRecord(_) => formatter.write_str("type information record is missing"),
            Self::NonCanonicalId { .. } => {
                formatter.write_str("type information identity is not canonical")
            },
            Self::InvalidAlignment { align, .. } => {
                write!(formatter, "invalid type information alignment {align}")
            },
            Self::MissingReference { .. } => {
                formatter.write_str("type information reference is missing")
            },
        }
    }
}

/// A source-selection query found more than one matching owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TypeInfoSelectionError {
    /// Multiple selected source owners match one aggregate declaration.
    AmbiguousAssociatedDeclaration,
    /// Multiple selected source owners match one aggregate member type.
    AmbiguousAssociatedType,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum TypeInfoAssociatedDeclarationProvider {
    Executable {
        file: jai_base::FileId,
        declaration: ExecutableProviderDeclaration,
    },
    Token {
        file: Option<jai_base::FileId>,
    },
}

/// Whether reflection needs an initialized declaration or only its checked description.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum TypeInfoAssociatedDeclarationDemand {
    Value,
    Description,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TypeInfoAssociatedDeclarationKey {
    pub member: AggregateMemberId,
    pub provider: TypeInfoAssociatedDeclarationProvider,
    pub demand: TypeInfoAssociatedDeclarationDemand,
    pub instance: Option<AggregateInstanceKey>,
}

impl TypeInfoAssociatedDeclarationKey {
    pub fn executable(
        member: AggregateMemberId,
        file: jai_base::FileId,
        declaration: ExecutableProviderDeclaration,
        instance: Option<AggregateInstanceKey>,
    ) -> Self {
        Self {
            member,
            provider: TypeInfoAssociatedDeclarationProvider::Executable { file, declaration },
            demand: TypeInfoAssociatedDeclarationDemand::Value,
            instance,
        }
    }

    pub fn token(
        member: AggregateMemberId,
        file: Option<jai_base::FileId>,
        instance: Option<AggregateInstanceKey>,
    ) -> Self {
        Self {
            member,
            provider: TypeInfoAssociatedDeclarationProvider::Token { file },
            demand: TypeInfoAssociatedDeclarationDemand::Value,
            instance,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TypeInfoAssociatedDeclarationTypeKey {
    pub aggregate: AggregateKey,
    pub member: AggregateMemberId,
    pub provider_file: jai_base::FileId,
    pub provider: ExecutableProviderDeclaration,
    pub instance: Option<AggregateInstanceKey>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TypeInfoAssociatedDeclarationValue {
    Type(TypeId),
    Descriptive {
        value_type: TypeId,
        referred_type: Option<TypeId>,
    },
    Constant {
        ty: TypeId,
        value: crate::ConstId,
    },
    Procedure {
        ty: TypeId,
        value: Option<crate::ConstId>,
        attributes: TypeInfoProcedureDeclarationAttributes,
    },
}

impl TypeInfoAssociatedDeclarationValue {
    fn operands(self) -> (TypeId, Option<crate::ConstantReference>) {
        use crate::ConstantReference;
        match self {
            Self::Type(ty) => (ty, None),
            Self::Descriptive {
                value_type,
                referred_type,
            } => (value_type, referred_type.map(ConstantReference::Type)),
            Self::Constant { ty, value } => (ty, Some(ConstantReference::Constant(value))),
            Self::Procedure { ty, value, .. } => (ty, value.map(ConstantReference::Constant)),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct TypeInfoProcedureDeclarationAttributes {
    pub elsewhere: bool,
    pub compile_time_only: bool,
    pub polymorphic: bool,
    pub intrinsic: bool,
    pub symmetric: bool,
    pub cpp_method: bool,
    pub cpp_non_pod_return: bool,
    pub expand_only: bool,
}

#[derive(Clone, Debug)]
pub struct SelectedTypeInfoDeclaration {
    pub value: TypeInfoAssociatedDeclarationValue,
    pub constant_origin: Option<crate::ConstantOrigin>,
    pub producer_receipt: Option<SemanticInputReceipt>,
    pub producer_data: Option<Arc<SemanticDataProjection>>,
    pub receipt: SemanticInputReceipt,
}

impl PartialEq for SelectedTypeInfoDeclaration {
    fn eq(&self, other: &Self) -> bool {
        self.value == other.value
            && self.constant_origin == other.constant_origin
            && self.receipt.same_inputs(&other.receipt)
            && same_producer_receipt(&self.producer_receipt, &other.producer_receipt)
            && same_producer_data(
                &self.producer_data,
                &other.producer_data,
                &self.producer_receipt,
            )
    }
}

impl Eq for SelectedTypeInfoDeclaration {}

impl SelectedTypeInfoDeclaration {
    fn merge_selected(&mut self, incoming: &Self) -> Result<(), TypeInfoError> {
        if self.value != incoming.value
            || self.constant_origin != incoming.constant_origin
            || (!self.receipt.same_inputs(&incoming.receipt)
                && !self.receipt.same_value_records(&incoming.receipt))
        {
            return Err(TypeInfoError::UnsupportedType(
                "associated declaration has conflicting selected results".into(),
            ));
        }
        merge_producer_inputs(
            &mut self.producer_receipt,
            &mut self.producer_data,
            &incoming.producer_receipt,
            &incoming.producer_data,
        )?;
        self.receipt = incoming.receipt.clone();
        Ok(())
    }

    fn merge_for_receiving(&mut self, incoming: &Self) -> Result<bool, TypeInfoError> {
        if self.value != incoming.value || self.constant_origin != incoming.constant_origin {
            return Err(TypeInfoError::UnsupportedType(
                "associated declaration has conflicting selected values or origins".into(),
            ));
        }
        validate_producer_input(&self.producer_receipt, &self.producer_data)?;
        validate_producer_input(&incoming.producer_receipt, &incoming.producer_data)?;
        let same_producer = self
            .producer_receipt
            .as_ref()
            .zip(incoming.producer_receipt.as_ref())
            .is_some_and(|(previous, incoming_receipt)| {
                previous.same_inputs(incoming_receipt)
                    && self.producer_data.is_some()
                    && incoming.producer_data.is_some()
            });
        if !same_producer && !self.receipt.same_inputs(&incoming.receipt) {
            return Err(TypeInfoError::UnsupportedType(
                "associated declaration has incompatible consumer receipts without a shared producer proof".into(),
            ));
        }
        let mut producer_receipt = self.producer_receipt.clone();
        let mut producer_data = self.producer_data.clone();
        merge_producer_inputs(
            &mut producer_receipt,
            &mut producer_data,
            &incoming.producer_receipt,
            &incoming.producer_data,
        )?;
        self.producer_receipt = producer_receipt;
        self.producer_data = producer_data;
        Ok(same_producer)
    }
}

#[derive(Clone, Debug)]
pub struct SelectedTypeInfoDeclarationType {
    pub ty: TypeId,
    pub producer_receipt: Option<SemanticInputReceipt>,
    pub producer_data: Option<Arc<SemanticDataProjection>>,
    pub receipt: SemanticInputReceipt,
}

impl PartialEq for SelectedTypeInfoDeclarationType {
    fn eq(&self, other: &Self) -> bool {
        self.ty == other.ty
            && self.receipt.same_inputs(&other.receipt)
            && same_producer_receipt(&self.producer_receipt, &other.producer_receipt)
            && same_producer_data(
                &self.producer_data,
                &other.producer_data,
                &self.producer_receipt,
            )
    }
}

impl Eq for SelectedTypeInfoDeclarationType {}

impl SelectedTypeInfoDeclarationType {
    fn merge_selected(&mut self, incoming: &Self) -> Result<(), TypeInfoError> {
        if self.ty != incoming.ty
            || (!self.receipt.same_inputs(&incoming.receipt)
                && !self.receipt.same_value_records(&incoming.receipt))
        {
            return Err(TypeInfoError::UnsupportedType(
                "associated type has conflicting selected results".into(),
            ));
        }
        merge_producer_inputs(
            &mut self.producer_receipt,
            &mut self.producer_data,
            &incoming.producer_receipt,
            &incoming.producer_data,
        )?;
        self.receipt = incoming.receipt.clone();
        Ok(())
    }

    fn merge_for_receiving(&mut self, incoming: &Self) -> Result<bool, TypeInfoError> {
        if self.ty != incoming.ty {
            return Err(TypeInfoError::UnsupportedType(
                "associated type has conflicting selected values".into(),
            ));
        }
        validate_producer_input(&self.producer_receipt, &self.producer_data)?;
        validate_producer_input(&incoming.producer_receipt, &incoming.producer_data)?;
        let same_producer = self
            .producer_receipt
            .as_ref()
            .zip(incoming.producer_receipt.as_ref())
            .is_some_and(|(previous, incoming_receipt)| {
                previous.same_inputs(incoming_receipt)
                    && self.producer_data.is_some()
                    && incoming.producer_data.is_some()
            });
        if !same_producer && !self.receipt.same_inputs(&incoming.receipt) {
            return Err(TypeInfoError::UnsupportedType(
                "associated type has incompatible consumer receipts without a shared producer proof".into(),
            ));
        }
        let mut producer_receipt = self.producer_receipt.clone();
        let mut producer_data = self.producer_data.clone();
        merge_producer_inputs(
            &mut producer_receipt,
            &mut producer_data,
            &incoming.producer_receipt,
            &incoming.producer_data,
        )?;
        self.producer_receipt = producer_receipt;
        self.producer_data = producer_data;
        Ok(same_producer)
    }
}

fn validate_producer_input(
    receipt: &Option<SemanticInputReceipt>,
    data: &Option<Arc<SemanticDataProjection>>,
) -> Result<(), TypeInfoError> {
    match (receipt, data) {
        (Some(receipt), Some(data)) => data
            .records()
            .authenticates(receipt)
            .map_err(TypeInfoError::InvalidatedInputs)?,
        (None, None) => return Ok(()),
        _ => {
            return Err(TypeInfoError::UnsupportedType(
                "producer data and its authenticating receipt must be retained together".into(),
            ));
        },
    }
    Ok(())
}

fn merge_producer_inputs(
    receipt: &mut Option<SemanticInputReceipt>,
    data: &mut Option<Arc<SemanticDataProjection>>,
    incoming_receipt: &Option<SemanticInputReceipt>,
    incoming_data: &Option<Arc<SemanticDataProjection>>,
) -> Result<(), TypeInfoError> {
    if (incoming_data.is_some() && incoming_receipt.is_none())
        || (data.is_some() && receipt.is_none())
    {
        return Err(TypeInfoError::UnsupportedType(
            "producer data and its receipt must be retained together".into(),
        ));
    }
    if let (Some(previous), Some(incoming)) = (receipt.as_ref(), incoming_receipt)
        && !previous.same_inputs(incoming)
    {
        return Err(TypeInfoError::UnsupportedType(
            "associated declaration producer receipts conflict".into(),
        ));
    }
    if let (Some(producer), Some(projection)) = (incoming_receipt, incoming_data) {
        projection
            .records()
            .authenticates(producer)
            .map_err(TypeInfoError::InvalidatedInputs)?;
    }
    if receipt.is_none() {
        *receipt = incoming_receipt.clone();
    }
    if data.is_none() {
        *data = incoming_data.clone();
    }
    Ok(())
}

fn same_producer_receipt(
    left: &Option<SemanticInputReceipt>,
    right: &Option<SemanticInputReceipt>,
) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => left.same_inputs(right),
        (None, None) => true,
        _ => false,
    }
}

fn same_producer_data(
    left: &Option<Arc<SemanticDataProjection>>,
    right: &Option<Arc<SemanticDataProjection>>,
    receipt: &Option<SemanticInputReceipt>,
) -> bool {
    match (left, right, receipt) {
        (None, None, _) => true,
        (Some(left), Some(right), Some(receipt)) => {
            left.records().authenticates(receipt).is_ok()
                && right.records().authenticates(receipt).is_ok()
        },
        (Some(left), Some(right), None) => Arc::ptr_eq(left, right),
        _ => false,
    }
}

/// The selected declaration results a Type_Info request actually consulted.
/// Source aggregate records retain membership; these facts stay with the
/// reflection graph rather than being written back into those records.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TypeInfoGenerationInputs {
    associated_declarations:
        BTreeMap<TypeInfoAssociatedDeclarationKey, SelectedTypeInfoDeclaration>,
    associated_declaration_types:
        BTreeMap<TypeInfoAssociatedDeclarationTypeKey, SelectedTypeInfoDeclarationType>,
}

impl TypeInfoGenerationInputs {
    /// The consumer-local operands of each retained declaration and the receipt
    /// that issued them. Producer data can use different numeric IDs.
    pub(crate) fn declaration_operands(
        &self,
    ) -> impl Iterator<
        Item = (
            &SemanticInputReceipt,
            TypeId,
            Option<crate::ConstantReference>,
        ),
    > {
        self.associated_declarations
            .values()
            .map(|selected| {
                let (ty, operand) = selected.value.operands();
                (&selected.receipt, ty, operand)
            })
            .chain(
                self.associated_declaration_types
                    .values()
                    .map(|selected| (&selected.receipt, selected.ty, None)),
            )
    }

    /// Consumer-local value references required to transfer these declarations.
    pub fn value_references(&self) -> impl Iterator<Item = crate::ConstantReference> {
        self.declaration_operands().flat_map(|(_, ty, operand)| {
            std::iter::once(crate::ConstantReference::Type(ty)).chain(operand)
        })
    }

    pub fn consumer_receipts(&self) -> impl Iterator<Item = &SemanticInputReceipt> {
        self.associated_declarations
            .values()
            .map(|selected| &selected.receipt)
            .chain(
                self.associated_declaration_types
                    .values()
                    .map(|selected| &selected.receipt),
            )
    }

    pub fn associated_declarations(
        &self,
    ) -> impl Iterator<
        Item = (
            &TypeInfoAssociatedDeclarationKey,
            &SelectedTypeInfoDeclaration,
        ),
    > {
        self.associated_declarations.iter()
    }

    pub fn associated_declaration_types(
        &self,
    ) -> impl Iterator<
        Item = (
            &TypeInfoAssociatedDeclarationTypeKey,
            &SelectedTypeInfoDeclarationType,
        ),
    > {
        self.associated_declaration_types.iter()
    }

    pub fn insert(
        &mut self,
        key: TypeInfoAssociatedDeclarationKey,
        value: SelectedTypeInfoDeclaration,
    ) -> Option<SelectedTypeInfoDeclaration> {
        self.associated_declarations.insert(key, value)
    }

    pub fn insert_associated_declaration_type(
        &mut self,
        key: TypeInfoAssociatedDeclarationTypeKey,
        ty: SelectedTypeInfoDeclarationType,
    ) -> Option<SelectedTypeInfoDeclarationType> {
        self.associated_declaration_types.insert(key, ty)
    }

    fn merge_declaration(
        &mut self,
        key: TypeInfoAssociatedDeclarationKey,
        value: SelectedTypeInfoDeclaration,
    ) -> Result<(), TypeInfoError> {
        use std::collections::btree_map::Entry;
        match self.associated_declarations.entry(key) {
            Entry::Occupied(mut entry) => entry.get_mut().merge_selected(&value).map_err(|_| {
                TypeInfoError::UnsupportedType(format!(
                    "associated declaration {} has conflicting selected owner results",
                    key.member.ordinal
                ))
            }),
            Entry::Vacant(entry) => {
                entry.insert(value);
                Ok(())
            },
        }
    }

    pub fn merge(&mut self, other: Self) -> Result<(), TypeInfoError> {
        let mut merged = self.clone();
        for (key, value) in other.associated_declarations {
            merged.merge_declaration(key, value)?;
        }
        for (key, value) in other.associated_declaration_types {
            if let Some(previous) = merged.associated_declaration_types.get_mut(&key) {
                previous.merge_selected(&value).map_err(|_| {
                    TypeInfoError::UnsupportedType(format!(
                        "associated declaration {} has conflicting selected types",
                        key.member.ordinal
                    ))
                })?;
            } else {
                merged.associated_declaration_types.insert(key, value);
            }
        }
        *self = merged;
        Ok(())
    }

    /// Merge source selections from metadata owners against the executing
    /// construction. Consumer receipts must authenticate there; when the same
    /// producer proof is retained, stale consumer images may be replaced by an
    /// authenticated receiving image.
    pub fn merge_for_receiving(
        sources: impl IntoIterator<Item = Self>,
        receiving: &crate::SemanticConstruction<'_>,
    ) -> Result<Self, TypeInfoError> {
        struct Pending<T> {
            selected: T,
            consumer_receipts: Vec<SemanticInputReceipt>,
            shared_producer_proof: bool,
        }

        let mut declarations = BTreeMap::<
            TypeInfoAssociatedDeclarationKey,
            Pending<SelectedTypeInfoDeclaration>,
        >::new();
        let mut declaration_types = BTreeMap::<
            TypeInfoAssociatedDeclarationTypeKey,
            Pending<SelectedTypeInfoDeclarationType>,
        >::new();
        for source in sources {
            for (key, incoming) in source.associated_declarations {
                validate_producer_input(&incoming.producer_receipt, &incoming.producer_data)?;
                if let Some(previous) = declarations.get_mut(&key) {
                    previous.shared_producer_proof &=
                        previous.selected.merge_for_receiving(&incoming)?;
                    previous.consumer_receipts.push(incoming.receipt.clone());
                } else {
                    declarations.insert(key, Pending {
                        shared_producer_proof: incoming.producer_receipt.is_some()
                            && incoming.producer_data.is_some(),
                        consumer_receipts: vec![incoming.receipt.clone()],
                        selected: incoming,
                    });
                }
            }
            for (key, incoming) in source.associated_declaration_types {
                validate_producer_input(&incoming.producer_receipt, &incoming.producer_data)?;
                if let Some(previous) = declaration_types.get_mut(&key) {
                    previous.shared_producer_proof &=
                        previous.selected.merge_for_receiving(&incoming)?;
                    previous.consumer_receipts.push(incoming.receipt.clone());
                } else {
                    declaration_types.insert(key, Pending {
                        shared_producer_proof: incoming.producer_receipt.is_some()
                            && incoming.producer_data.is_some(),
                        consumer_receipts: vec![incoming.receipt.clone()],
                        selected: incoming,
                    });
                }
            }
        }

        let mut merged = Self::default();
        for (key, mut pending) in declarations {
            pending.selected.receipt = receiving_consumer_receipt(
                receiving,
                pending.consumer_receipts,
                pending.shared_producer_proof,
            )?;
            merged.associated_declarations.insert(key, pending.selected);
        }
        for (key, mut pending) in declaration_types {
            pending.selected.receipt = receiving_consumer_receipt(
                receiving,
                pending.consumer_receipts,
                pending.shared_producer_proof,
            )?;
            merged
                .associated_declaration_types
                .insert(key, pending.selected);
        }
        let receipts = merged
            .associated_declarations
            .values()
            .map(|selected| &selected.receipt)
            .chain(
                merged
                    .associated_declaration_types
                    .values()
                    .map(|selected| &selected.receipt),
            )
            .collect::<Vec<_>>();
        if !receipts.is_empty() {
            receiving
                .admit_selected_receipts(receipts)
                .map_err(TypeInfoError::InvalidatedInputs)?;
        }
        Ok(merged)
    }

    pub(crate) fn merge_matching(&self, supplied: &Self) -> Result<Self, TypeInfoError> {
        let mut merged = self.clone();
        for key in self.associated_declarations.keys() {
            if let Some(incoming) = supplied.associated_declarations.get(key) {
                merged
                    .associated_declarations
                    .get_mut(key)
                    .expect("cloned Type_Info declaration input")
                    .merge_selected(incoming)?;
            }
        }
        for key in self.associated_declaration_types.keys() {
            if let Some(incoming) = supplied.associated_declaration_types.get(key) {
                merged
                    .associated_declaration_types
                    .get_mut(key)
                    .expect("cloned Type_Info associated type input")
                    .merge_selected(incoming)?;
            }
        }
        Ok(merged)
    }

    pub fn compatible_for_reuse(&self, supplied: &Self) -> Result<(), TypeInfoError> {
        for (key, previous) in &self.associated_declarations {
            if let Some(selected) = supplied.associated_declarations.get(key) {
                let mut previous = previous.clone();
                previous.merge_selected(selected).map_err(|_| {
                    TypeInfoError::UnsupportedType(format!(
                        "cached Type_Info associated declaration {} has changed selected inputs",
                        key.member.ordinal
                    ))
                })?;
            }
        }
        for (key, previous) in &self.associated_declaration_types {
            if let Some(selected) = supplied.associated_declaration_types.get(key) {
                let mut previous = previous.clone();
                previous.merge_selected(selected).map_err(|_| {
                    TypeInfoError::UnsupportedType(format!(
                        "cached Type_Info associated type {} has changed selected inputs",
                        key.member.ordinal
                    ))
                })?;
            }
        }
        Ok(())
    }

    pub fn selected_for(
        &self,
        member: AggregateMemberId,
        source: AggregateMemberSource,
        instance: Option<AggregateInstanceKey>,
    ) -> Result<
        Option<(
            &SelectedTypeInfoDeclaration,
            TypeInfoAssociatedDeclarationKey,
        )>,
        TypeInfoSelectionError,
    > {
        self.selected_for_demand(
            member,
            source,
            instance,
            TypeInfoAssociatedDeclarationDemand::Value,
        )
    }

    pub(crate) fn selected_for_demand(
        &self,
        member: AggregateMemberId,
        source: AggregateMemberSource,
        instance: Option<AggregateInstanceKey>,
        demand: TypeInfoAssociatedDeclarationDemand,
    ) -> Result<
        Option<(
            &SelectedTypeInfoDeclaration,
            TypeInfoAssociatedDeclarationKey,
        )>,
        TypeInfoSelectionError,
    > {
        let matching = |key: &TypeInfoAssociatedDeclarationKey| {
            key.member == member
                && key.instance == instance
                && matches!(
                    key.provider,
                    TypeInfoAssociatedDeclarationProvider::Executable { file, declaration }
                        if file == source.file
                            && declaration.source.owner.map_instance(|owner| owner.unit) == source.owner
                            && declaration.source.revision == source.revision
                            && declaration.declaration_slot == source.declaration.0
                )
        };
        let mut exact = None;
        let mut fallback = Ok(None);
        for (key, value) in self
            .associated_declarations
            .iter()
            .filter(|(key, _)| matching(key))
        {
            let selection = Some((value, *key));
            if key.demand == demand {
                if exact.is_some() {
                    return Err(TypeInfoSelectionError::AmbiguousAssociatedDeclaration);
                }
                exact = selection;
            } else if demand == TypeInfoAssociatedDeclarationDemand::Description {
                // Value ambiguity matters only when no exact description exists.
                fallback = if matches!(fallback, Ok(None)) {
                    Ok(selection)
                } else {
                    Err(TypeInfoSelectionError::AmbiguousAssociatedDeclaration)
                };
            }
        }
        match exact {
            Some(selected) => Ok(Some(selected)),
            None => fallback,
        }
    }

    pub fn selected_type_for(
        &self,
        aggregate: &AggregateKey,
        member: AggregateMemberId,
        source: AggregateMemberSource,
        instance: Option<AggregateInstanceKey>,
    ) -> Result<
        Option<(
            &SelectedTypeInfoDeclarationType,
            TypeInfoAssociatedDeclarationTypeKey,
        )>,
        TypeInfoSelectionError,
    > {
        let mut selected = self.associated_declaration_types.iter().filter(|(key, _)| {
            &key.aggregate == aggregate
                && key.member == member
                && key.instance == instance
                && key.provider_file == source.file
                && key.provider.source.owner.map_instance(|owner| owner.unit) == source.owner
                && key.provider.source.revision == source.revision
                && key.provider.declaration_slot == source.declaration.0
        });
        let Some((key, value)) = selected.next() else {
            return Ok(None);
        };
        if selected.next().is_some() {
            return Err(TypeInfoSelectionError::AmbiguousAssociatedType);
        }
        Ok(Some((value, key.clone())))
    }

    pub fn rebind_value_receipts(
        &self,
        records: &crate::SemanticRecords<'_>,
    ) -> Result<Self, TypeInfoError> {
        let mut rebound = Self::default();
        for (key, selected) in &self.associated_declarations {
            let selected = SelectedTypeInfoDeclaration {
                value: selected.value,
                constant_origin: selected.constant_origin,
                producer_receipt: selected.producer_receipt.clone(),
                producer_data: selected.producer_data.clone(),
                receipt: selected
                    .receipt
                    .reselect_values(records)
                    .map_err(TypeInfoError::InvalidatedInputs)?,
            };
            rebound.insert(*key, selected);
        }
        for (key, selected) in &self.associated_declaration_types {
            let selected = SelectedTypeInfoDeclarationType {
                ty: selected.ty,
                producer_receipt: selected.producer_receipt.clone(),
                producer_data: selected.producer_data.clone(),
                receipt: selected
                    .receipt
                    .reselect_values(records)
                    .map_err(TypeInfoError::InvalidatedInputs)?,
            };
            rebound.insert_associated_declaration_type(key.clone(), selected);
        }
        Ok(rebound)
    }
}

fn receiving_consumer_receipt(
    receiving: &crate::SemanticConstruction<'_>,
    receipts: Vec<SemanticInputReceipt>,
    shared_producer_proof: bool,
) -> Result<SemanticInputReceipt, TypeInfoError> {
    if receipts.is_empty() {
        return Err(TypeInfoError::UnsupportedType(
            "Type_Info selection has no consumer receipt".into(),
        ));
    }
    if shared_producer_proof {
        let mut refusal = None;
        let mut authenticated = None;
        for receipt in receipts {
            match receiving.prepare_selected_receipts(std::iter::once(&receipt)) {
                Ok(prepared) => {
                    if authenticated.is_none() {
                        authenticated = Some(prepared.receipt().clone());
                    }
                },
                Err(error) => {
                    if error == crate::SemanticInputError::NotImageConstruction
                        && receiving.authenticate_derived_receipt(&receipt).is_ok()
                    {
                        if authenticated.is_none() {
                            authenticated = Some(receipt);
                        }
                        continue;
                    }
                    if refusal.is_none() {
                        refusal = Some(error);
                    }
                },
            }
        }
        return authenticated.ok_or_else(|| {
            TypeInfoError::InvalidatedInputs(
                refusal.unwrap_or(crate::SemanticInputError::DifferentImage),
            )
        });
    }

    let first = &receipts[0];
    if receipts
        .iter()
        .skip(1)
        .any(|receipt| !first.same_inputs(receipt))
    {
        return Err(TypeInfoError::UnsupportedType(
            "Type_Info consumer receipts differ without a shared producer proof".into(),
        ));
    }
    match receiving.prepare_selected_receipts(receipts.iter()) {
        Ok(prepared) => Ok(prepared.receipt().clone()),
        Err(crate::SemanticInputError::NotImageConstruction) => {
            receiving
                .authenticate_derived_receipt(first)
                .map_err(TypeInfoError::InvalidatedInputs)?;
            Ok(receipts.into_iter().next().expect("nonempty receipts"))
        },
        Err(error) => Err(TypeInfoError::InvalidatedInputs(error)),
    }
}

impl From<LayoutError> for TypeInfoError {
    fn from(error: LayoutError) -> Self {
        Self::Layout(error)
    }
}

/// The compiler-owned semantic reflection graph. It deliberately stores
/// references as `TypeInfoId`s rather than Rust references or target
/// addresses, so recursive types can be allocated in one phase and filled in
/// a second phase before a backend publishes read-only runtime objects.
#[derive(Clone, Debug)]
pub struct TypeInfoStore {
    identity: Arc<TypeInfoStoreIdentity>,
    metadata_owner: Option<MetadataOwnerId>,
    infos: Arc<Vec<TypeInfo>>,
    ids: Arc<BTreeMap<TypeId, BTreeMap<TargetSpec, TypeInfoId>>>,
    associated_procedures:
        BTreeMap<AssociatedProcedureTypeInfoKey, AssociatedProcedureTypeInfoState>,
    semantic_receipts: BTreeMap<(TypeInfoId, TargetSpec), crate::SemanticTypeReceipt>,
    generation_inputs: BTreeMap<TypeInfoId, TypeInfoGenerationInputs>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct AssociatedProcedureTypeInfoKey {
    source_type: TypeId,
    target: TargetSpec,
    declaration: TypeInfoAssociatedDeclarationKey,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AssociatedProcedureTypeInfoState {
    InProgress(TypeInfoId),
    Complete(TypeInfoId),
}

/// Immutable reflection records and the source receipts that authenticate them.
#[derive(Clone, Debug)]
pub struct TypeInfoGraph {
    identity: Arc<TypeInfoStoreIdentity>,
    metadata_owner: Option<MetadataOwnerId>,
    infos: BTreeMap<TypeInfoId, TypeInfo>,
    source_index: OnceLock<Arc<TypeInfoSourceIndex>>,
    semantic_receipts: BTreeMap<(TypeInfoId, TargetSpec), crate::SemanticTypeReceipt>,
    generation_inputs: BTreeMap<TypeInfoId, TypeInfoGenerationInputs>,
}

/// Only reverse readers pay for this index. Most graphs have one target;
/// keep full target keys only for additional targets of the same type.
#[derive(Debug, Default)]
struct TypeInfoSourceIndex {
    first: jai_base::HashMap<TypeId, TypeInfoId>,
    other_targets: jai_base::HashMap<(TypeId, TargetSpec), TypeInfoId>,
}

/// An immutable published reflection graph and the source data needed to encode
/// its values in a destination's declared Preload layout.
#[derive(Clone, Debug)]
pub struct PublishedTypeInfoGraph {
    pub root: TypeInfoId,
    infos: Vec<TypeInfo>,
    pub constants: BTreeMap<crate::ConstId, crate::ConstantValue>,
    pub source_receipts: BTreeMap<TypeInfoId, crate::SemanticTypeReceipt>,
    pub generation_inputs: BTreeMap<TypeInfoId, TypeInfoGenerationInputs>,
    source_infos: BTreeMap<TypeInfoId, TypeInfo>,
    source_constant_ids: BTreeMap<crate::ConstId, crate::ConstId>,
    source_data: Arc<SemanticDataProjection>,
}

impl PublishedTypeInfoGraph {
    /// `infos` must follow the unique published ID order of `source_infos`.
    pub fn new(
        root: TypeInfoId,
        infos: Vec<TypeInfo>,
        constants: BTreeMap<crate::ConstId, crate::ConstantValue>,
        source_receipts: BTreeMap<TypeInfoId, crate::SemanticTypeReceipt>,
        generation_inputs: BTreeMap<TypeInfoId, TypeInfoGenerationInputs>,
        source_infos: BTreeMap<TypeInfoId, TypeInfo>,
        source_constant_ids: BTreeMap<crate::ConstId, crate::ConstId>,
    ) -> Result<Self, crate::SemanticInputError> {
        if !root.is_published_image()
            || source_infos.len() != infos.len()
            || !source_infos.contains_key(&root)
            || infos
                .iter()
                .zip(&source_infos)
                .any(|(info, (&id, source))| {
                    !id.is_published_image()
                        || info.id != id
                        || source.id != id
                        || source.source != info.source
                        || source.is_canonical != info.is_canonical
                        || source_receipts
                            .get(&id)
                            .is_none_or(|receipt| receipt.root_type() != info.source.ty.type_id())
                })
            || constants
                .keys()
                .any(|id| id.published_image_index().is_none())
            || constants.len() != source_constant_ids.len()
            || constants
                .keys()
                .any(|id| !source_constant_ids.contains_key(id))
            || source_constant_ids
                .values()
                .any(|id| id.interned_index().is_none())
            || source_constant_ids.values().collect::<BTreeSet<_>>().len()
                != source_constant_ids.len()
        {
            return Err(crate::SemanticInputError::DifferentImage);
        }
        let source_data = Arc::new(SemanticDataProjection::from_reflection_records(
            source_receipts.values(),
            generation_inputs
                .values()
                .flat_map(TypeInfoGenerationInputs::consumer_receipts),
            source_constant_ids.values().copied(),
        )?);
        let source_records = source_data.records();
        if source_constant_ids
            .values()
            .any(|id| source_records.constant_record(*id).is_none())
        {
            return Err(crate::SemanticInputError::MissingConstant(
                *source_constant_ids
                    .values()
                    .find(|id| source_records.constant_record(**id).is_none())
                    .expect("a missing source constant was found"),
            ));
        }
        Ok(Self {
            root,
            infos,
            constants,
            source_receipts,
            generation_inputs,
            source_infos,
            source_constant_ids,
            source_data,
        })
    }

    /// Published records in ascending ID order, not necessarily contiguous.
    pub fn infos(&self) -> &[TypeInfo] {
        &self.infos
    }

    pub fn get(&self, id: TypeInfoId) -> Option<&TypeInfo> {
        let index = self.infos.binary_search_by_key(&id, |info| info.id).ok()?;
        Some(&self.infos[index])
    }

    pub fn procedure_references(
        &self,
        roots: impl IntoIterator<Item = crate::ConstId>,
    ) -> crate::ProcedureConstantReferences {
        crate::constants::procedure_references_from(roots, |id| self.constants.get(&id))
    }

    pub fn source_receipt(&self, id: TypeInfoId) -> Option<&crate::SemanticTypeReceipt> {
        self.source_receipts.get(&id)
    }

    pub fn generation_inputs(&self, id: TypeInfoId) -> Option<&TypeInfoGenerationInputs> {
        self.generation_inputs.get(&id)
    }

    pub fn source_info(&self, id: TypeInfoId) -> Option<&TypeInfo> {
        self.source_infos.get(&id)
    }

    /// Find the published record for a type owned by this graph's source
    /// semantic store. Type IDs alone are not unique across semantic owners.
    pub fn source_type_info_id(&self, source_type: TypeId) -> Option<TypeInfoId> {
        let source_owner = self.source_data.stores().owner_id();
        let target = self.get(self.root)?.source.target;
        let mut matches = self
            .source_infos
            .iter()
            .filter(|(_, info)| {
                info.is_canonical
                    && info.source.ty.owner() == source_owner
                    && info.source.ty.type_id() == source_type
                    && info.source.target.same_semantics(&target)
            })
            .map(|(id, _)| *id);
        let found = matches.next()?;
        matches.next().is_none().then_some(found)
    }

    pub fn source_constant_id(&self, published: crate::ConstId) -> Option<crate::ConstId> {
        self.source_constant_ids.get(&published).copied()
    }

    pub fn source_data(&self) -> &SemanticDataProjection {
        &self.source_data
    }

    /// Check a re-publication without replacing the first retained source proof.
    pub fn compatible_for_reuse(&self, supplied: &Self) -> Result<(), TypeInfoGraphConflict> {
        if self.root != supplied.root
            || self.infos != supplied.infos
            || self.constants != supplied.constants
            || self.source_infos != supplied.source_infos
            || self.source_constant_ids != supplied.source_constant_ids
        {
            return Err(TypeInfoGraphConflict::Record(self.root));
        }
        for (id, receipt) in &self.source_receipts {
            let Some(incoming) = supplied.source_receipts.get(id) else {
                return Err(TypeInfoGraphConflict::Record(*id));
            };
            if !receipt.compatible_facts(incoming) && !incoming.compatible_facts(receipt) {
                return Err(TypeInfoGraphConflict::Record(*id));
            }
        }
        if self.source_receipts.len() != supplied.source_receipts.len() {
            return Err(TypeInfoGraphConflict::Record(self.root));
        }
        for (id, previous) in &self.generation_inputs {
            if let Some(incoming) = supplied.generation_inputs.get(id) {
                previous
                    .compatible_for_reuse(incoming)
                    .map_err(|_| TypeInfoGraphConflict::Record(*id))?;
            }
        }
        Ok(())
    }
}

impl PartialEq for PublishedTypeInfoGraph {
    fn eq(&self, other: &Self) -> bool {
        self.root == other.root
            && self.infos == other.infos
            && self.constants == other.constants
            && self.source_infos == other.source_infos
            && self.source_constant_ids == other.source_constant_ids
            && self.source_receipts.len() == other.source_receipts.len()
            && self.source_receipts.iter().all(|(id, receipt)| {
                other
                    .source_receipts
                    .get(id)
                    .is_some_and(|other| receipt.same_facts(other))
            })
            && self.generation_inputs == other.generation_inputs
    }
}

impl Eq for PublishedTypeInfoGraph {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TypeInfoGraphConflict {
    Owner,
    Record(TypeInfoId),
}

impl PartialEq for TypeInfoGraph {
    fn eq(&self, other: &Self) -> bool {
        self.shares_owner(other)
            && self.metadata_owner == other.metadata_owner
            && self.infos == other.infos
            && self.semantic_receipts.len() == other.semantic_receipts.len()
            && self.semantic_receipts.iter().all(|(key, receipt)| {
                other
                    .semantic_receipts
                    .get(key)
                    .is_some_and(|other| receipt.same_facts(other))
            })
            && self.generation_inputs == other.generation_inputs
    }
}

impl Eq for TypeInfoGraph {}

impl Default for TypeInfoStore {
    fn default() -> Self {
        Self {
            identity: Arc::new(TypeInfoStoreIdentity),
            metadata_owner: None,
            infos: Arc::new(Vec::new()),
            ids: Arc::new(BTreeMap::new()),
            associated_procedures: BTreeMap::new(),
            semantic_receipts: BTreeMap::new(),
            generation_inputs: BTreeMap::new(),
        }
    }
}

impl TypeInfoStore {
    /// Freeze all records, generation inputs and receipts. Uniquely held
    /// records move; an outstanding shared snapshot keeps its own copy.
    pub fn into_frozen(self) -> TypeInfoGraph {
        self.into()
    }
    pub fn new() -> Self {
        Self::default()
    }

    pub fn identity(&self) -> Arc<TypeInfoStoreIdentity> {
        Arc::clone(&self.identity)
    }
    pub fn metadata_owner(&self) -> Option<MetadataOwnerId> {
        self.metadata_owner
    }

    pub fn set_metadata_owner(&mut self, owner: MetadataOwnerId) {
        self.metadata_owner = Some(owner);
    }

    pub fn capture_graph(&self, root: TypeInfoId) -> Arc<TypeInfoGraph> {
        TypeInfoRead::capture_graph(self, root)
    }

    /// Capture one emitted local descriptor together with its embedded value
    /// operands. A handle constant names metadata, not its storage children.
    /// Their pins come from this descriptor's issuing receipt, not from the
    /// consumer's current store. No source aggregate layout is transferred.
    pub fn capture_emitted_handle(
        &self,
        owner: MetadataOwnerId,
        root: TypeInfoId,
        source: TypeInfoSource,
    ) -> Result<(TypeInfoGraph, Option<SemanticInputReceipt>), SemanticInputError> {
        if self.metadata_owner() != Some(owner) {
            return Err(SemanticInputError::DifferentOwner);
        }
        let info = self.get(root).ok_or(SemanticInputError::DifferentImage)?;
        if info.source.ty.owner() != source.ty.owner() {
            return Err(SemanticInputError::DifferentOwner);
        }
        if info.source != source {
            return Err(SemanticInputError::DifferentImage);
        }
        let issuer = self
            .semantic_receipt(root, &source.target)
            .ok_or(SemanticInputError::DifferentImage)?;
        if issuer.owner_id() != source.ty.owner() || issuer.root_type() != source.ty.type_id() {
            return Err(SemanticInputError::NominalIssuerMismatch);
        }
        let graph = Arc::unwrap_or_clone(self.capture_graph(root));
        let mut types = BTreeSet::new();
        let mut constants = BTreeSet::new();
        for info in graph.iter() {
            let mut collect = |value: &crate::ConstantValue| {
                value.visit_semantic_references(|reference| match reference {
                    crate::ConstantReference::Type(ty) => {
                        types.insert(ty);
                    },
                    crate::ConstantReference::Constant(value) => {
                        constants.insert(value);
                    },
                });
            };
            match &info.data {
                TypeInfoData::Struct {
                    constant_storage,
                    tagged_union_bindings,
                    ..
                } => {
                    for entry in constant_storage {
                        if let TypeInfoConstant::Value(value) = &entry.value {
                            collect(value);
                        }
                    }
                    constants.extend(tagged_union_bindings.iter().map(|(_, tag)| *tag));
                },
                TypeInfoData::Enum { values, .. } => {
                    for value in values {
                        collect(value);
                    }
                },
                TypeInfoData::None
                | TypeInfoData::Integer { .. }
                | TypeInfoData::Float { .. }
                | TypeInfoData::Pointer { .. }
                | TypeInfoData::Array { .. }
                | TypeInfoData::Procedure { .. }
                | TypeInfoData::Variant { .. } => {},
            }
        }
        let operands = if types.is_empty() && constants.is_empty() {
            None
        } else {
            Some(issuer.emitted_values(types, constants)?)
        };
        Ok((graph, operands))
    }

    /// Remove reflection records published after `len`, including the lookup
    /// entries that point into the append-only arena.
    pub fn truncate(&mut self, len: usize) {
        if len >= self.infos.len() {
            return;
        }
        Arc::make_mut(&mut self.infos).truncate(len);
        Arc::make_mut(&mut self.ids).retain(|_, targets| {
            targets.retain(|_, id| id.interned_index().is_some_and(|index| index < len as u32));
            !targets.is_empty()
        });
        self.semantic_receipts
            .retain(|(id, _), _| id.interned_index().is_some_and(|index| index < len as u32));
        self.generation_inputs
            .retain(|id, _| id.interned_index().is_some_and(|index| index < len as u32));
        self.associated_procedures.retain(|_, state| {
            let id = match state {
                AssociatedProcedureTypeInfoState::InProgress(id)
                | AssociatedProcedureTypeInfoState::Complete(id) => id,
            };
            id.interned_index().is_some_and(|index| index < len as u32)
        });
    }
    pub fn get(&self, id: TypeInfoId) -> Option<&TypeInfo> {
        self.infos.get(id.interned_index()? as usize)
    }
    /// One immutable selection of the record arena. Other metadata (including
    /// generation receipts) remains with the store. A writer uses copy-on-write.
    pub fn shared_records(&self) -> Arc<Vec<TypeInfo>> {
        Arc::clone(&self.infos)
    }
    pub fn iter(&self) -> impl Iterator<Item = &TypeInfo> {
        self.infos.iter()
    }
    pub fn len(&self) -> usize {
        self.infos.len()
    }
    pub fn is_empty(&self) -> bool {
        self.infos.is_empty()
    }

    /// The first canonical record for `source_type` on any target. Stores are
    /// target-local, so the source type identity is sufficient for VM boxing
    /// after semantic lowering has selected the active target.
    pub fn find_source_type(&self, source_type: TypeId) -> Option<TypeInfoId> {
        self.ids.get(&source_type)?.values().min().copied()
    }

    /// The record that stands for `source_type` on `target`, including the
    /// source record of a bare polymorphic aggregate.
    pub fn record_of(&self, source_type: TypeId, target: &TargetSpec) -> Option<TypeInfoId> {
        self.ids.get(&source_type)?.get(target).copied()
    }

    pub fn semantic_receipt(
        &self,
        id: TypeInfoId,
        target: &TargetSpec,
    ) -> Option<&crate::SemanticTypeReceipt> {
        self.semantic_receipts.get(&(id, *target))
    }

    pub fn generation_inputs(&self, id: TypeInfoId) -> Option<&TypeInfoGenerationInputs> {
        self.generation_inputs.get(&id)
    }

    /// Freeze the source records and consumer-owned selected inputs used by
    /// these Type_Info stores.
    pub fn source_data_projection_for_stores<'a>(
        stores: impl IntoIterator<Item = &'a TypeInfoStore>,
    ) -> Result<SemanticDataProjection, crate::SemanticInputError> {
        let mut source_receipts = Vec::new();
        let mut consumer_receipts = Vec::new();
        for store in stores {
            for info in store.iter() {
                let Some(receipt) = store.semantic_receipt(info.id, &info.source.target) else {
                    return Err(crate::SemanticInputError::MissingType(
                        info.source.ty.type_id(),
                    ));
                };
                source_receipts.push(receipt);
                let Some(inputs) = store.generation_inputs(info.id) else {
                    continue;
                };
                consumer_receipts.extend(inputs.consumer_receipts());
            }
        }
        if source_receipts.is_empty() {
            return Err(crate::SemanticInputError::DifferentImage);
        }
        SemanticDataProjection::from_reflection_records(
            source_receipts,
            consumer_receipts,
            std::iter::empty(),
        )
    }

    pub fn verify_record(&self, id: TypeInfoId) -> Result<(), TypeInfoError> {
        let index = id
            .interned_index()
            .ok_or(TypeInfoError::MissingRecord(id))? as usize;
        let info = self
            .infos
            .get(index)
            .ok_or(TypeInfoError::MissingRecord(id))?;
        if info.id != id {
            return Err(TypeInfoError::NonCanonicalId {
                expected: TypeInfoId::Interned(index as u32),
                actual: info.id,
            });
        }
        if info.align == 0 || !info.align.is_power_of_two() {
            return Err(TypeInfoError::InvalidAlignment {
                id,
                align: info.align,
            });
        }
        for reference in info.data.referenced_type_infos() {
            if self.get(reference).is_none() {
                return Err(TypeInfoError::MissingReference { id, reference });
            }
        }
        Ok(())
    }

    pub fn verify(&self) -> Result<(), TypeInfoError> {
        for index in 0..self.infos.len() {
            self.verify_record(TypeInfoId::Interned(index as u32))?;
        }
        Ok(())
    }
}

impl TypeInfoGraph {
    /// Compose disjoint selected records without changing their source authority.
    pub fn merge(&mut self, other: Self) -> Result<(), TypeInfoGraphConflict> {
        if !self.shares_owner(&other) || self.metadata_owner != other.metadata_owner {
            return Err(TypeInfoGraphConflict::Owner);
        }
        for (id, info) in &other.infos {
            if self.infos.get(id).is_some_and(|previous| previous != info) {
                return Err(TypeInfoGraphConflict::Record(*id));
            }
        }
        for (key, receipt) in &other.semantic_receipts {
            if self
                .semantic_receipts
                .get(key)
                .is_some_and(|previous| !previous.same_facts(receipt))
            {
                return Err(TypeInfoGraphConflict::Record(key.0));
            }
        }
        let mut generation_inputs = self.generation_inputs.clone();
        for (id, inputs) in &other.generation_inputs {
            if let Some(previous) = generation_inputs.get_mut(id) {
                previous
                    .merge(inputs.clone())
                    .map_err(|_| TypeInfoGraphConflict::Record(*id))?;
            } else {
                generation_inputs.insert(*id, inputs.clone());
            }
        }
        self.source_index.take();
        self.infos.extend(other.infos);
        self.semantic_receipts.extend(other.semantic_receipts);
        self.generation_inputs = generation_inputs;
        Ok(())
    }
    pub fn identity(&self) -> Arc<TypeInfoStoreIdentity> {
        Arc::clone(&self.identity)
    }

    pub fn shares_owner(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.identity, &other.identity)
    }

    pub fn metadata_owner(&self) -> Option<MetadataOwnerId> {
        self.metadata_owner
    }

    pub fn get(&self, id: TypeInfoId) -> Option<&TypeInfo> {
        self.infos.get(&id)
    }

    pub fn iter(&self) -> impl Iterator<Item = &TypeInfo> {
        self.infos.values()
    }

    pub fn semantic_receipt(
        &self,
        id: TypeInfoId,
        target: &TargetSpec,
    ) -> Option<&crate::SemanticTypeReceipt> {
        self.semantic_receipts.get(&(id, *target))
    }

    pub fn generation_inputs(&self, id: TypeInfoId) -> Option<&TypeInfoGenerationInputs> {
        self.generation_inputs.get(&id)
    }

    /// Retain the source type records for one selected reflection record.
    ///
    /// Absence means this graph does not contain the record. A present record
    /// must retain the receipt that authenticated its source type.
    pub fn selected_source_data_projection(
        &self,
        id: TypeInfoId,
    ) -> Result<Option<SemanticDataProjection>, crate::SemanticInputError> {
        let Some(info) = self.get(id) else {
            return Ok(None);
        };
        let receipt = self.semantic_receipt(id, &info.source.target).ok_or(
            crate::SemanticInputError::MissingType(info.source.ty.type_id()),
        )?;
        SemanticDataProjection::from_reflection_records(
            [receipt],
            std::iter::empty(),
            std::iter::empty(),
        )
        .map(Some)
    }

    /// Retain the source operands of this graph for executable admission.
    /// A concrete source body's exact Content writer travels with the record.
    pub fn reflection_executable_receipt(
        &self,
    ) -> Result<SemanticInputReceipt, SemanticInputError> {
        let data = self.source_data_projection()?;
        data.reflection_executable_receipt(self.iter().filter_map(|info| {
            self.semantic_receipt(info.id, &info.source.target)
                .map(|receipt| {
                    (
                        receipt,
                        info.has_concrete_layout() && !info.is_polymorph_source(),
                    )
                })
        }))
    }

    /// Retain the source records and selected inputs that authenticate this graph.
    pub fn source_data_projection(
        &self,
    ) -> Result<SemanticDataProjection, crate::SemanticInputError> {
        let mut source_receipts = Vec::new();
        let mut consumer_receipts = Vec::new();
        for info in self.iter() {
            let receipt = self.semantic_receipt(info.id, &info.source.target).ok_or(
                crate::SemanticInputError::MissingType(info.source.ty.type_id()),
            )?;
            source_receipts.push(receipt);
            if let Some(inputs) = self.generation_inputs(info.id) {
                consumer_receipts.extend(inputs.consumer_receipts());
            }
        }
        SemanticDataProjection::from_reflection_records(
            source_receipts,
            consumer_receipts,
            std::iter::empty(),
        )
    }
}

impl From<TypeInfoStore> for TypeInfoGraph {
    fn from(store: TypeInfoStore) -> Self {
        Self {
            identity: store.identity,
            source_index: OnceLock::new(),
            metadata_owner: store.metadata_owner,
            infos: Arc::unwrap_or_clone(store.infos)
                .into_iter()
                .map(|info| (info.id, info))
                .collect(),
            semantic_receipts: store.semantic_receipts,
            generation_inputs: store.generation_inputs,
        }
    }
}
