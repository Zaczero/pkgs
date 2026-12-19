//! Failures while building or authorizing a frozen image, and their
//! translation into verifier diagnostics.

use jai_codetree::{CodeGraphImageError, CodeNodeId, CodeTreeVersion};
use jai_semantic_model::{
    AggregateId, ConstId, MetadataOwnerId, SemanticStoreOwnerId, SemanticUniverseId, TypeId,
    TypeInfoError, TypeInfoId,
};

use crate::{
    Function, VerifyConstantReason, VerifyError, VerifyErrorKind, VerifyTypeInfoReason,
    VerifyTypeShapeReason,
};

/// Failure while building or authorizing an immutable semantic image.
#[derive(thiserror::Error, Clone, Debug, PartialEq, Eq)]
pub enum FrozenSemanticImageError {
    #[error("execution metadata owner {0:?} is invalid")]
    InvalidExecutionOwner(MetadataOwnerId),
    #[error("semantic type {} is missing", .0.0)]
    MissingType(TypeId),
    /// A nested declaration's immutable type/value inputs could not be selected.
    #[error("nominal type {} inputs: {error:?}", .ty.0)]
    NominalTypeInput {
        ty: TypeId,
        error: jai_semantic_model::SemanticInputError,
    },
    #[error("descriptor type {}: {error}", .ty.0)]
    DescriptorRecord {
        ty: TypeId,
        error: jai_semantic_model::DescriptorRecordError,
    },
    #[error("semantic type {} is not demanded", .0.0)]
    UndemandedType(TypeId),
    #[error("semantic constant {0} is missing")]
    MissingConstant(ConstId),
    #[error("semantic constant {0} is not demanded")]
    UndemandedConstant(ConstId),
    #[error("semantic aggregate {} is missing", .0.0)]
    MissingAggregate(AggregateId),
    #[error("executable record selection conflicts: {0:?}")]
    ExecutableRecordConflict(jai_semantic_model::SemanticInputError),
    #[error("semantic aggregate {} is not demanded", .0.0)]
    UndemandedAggregate(AggregateId),
    #[error("enum member values for aggregate {} are not finalized", .0.0)]
    UnfinalizedEnumValues(AggregateId),
    #[error("semantic aggregate {} member `{member}` has a type pending instance completion", .aggregate.0)]
    UnresolvedAggregateMemberType {
        aggregate: AggregateId,
        member: String,
    },
    #[error("semantic aggregate {} has unpublished associated declarations", .0.0)]
    PendingAggregateMembers(AggregateId),
    #[error("aggregate {} constant {constant} is not in the selected semantic input", .aggregate.0)]
    MissingAggregateConstant {
        aggregate: AggregateId,
        constant: ConstId,
    },
    #[error("metadata owner {expected:?} has a store owned by {actual:?}")]
    MetadataOwnerMismatch {
        expected: MetadataOwnerId,
        actual: Option<MetadataOwnerId>,
    },
    #[error("conflicting Type_Info input for owner {owner:?}: {conflict:?}")]
    ConflictingTypeInfoInput {
        owner: MetadataOwnerId,
        conflict: jai_semantic_model::TypeInfoGraphConflict,
    },
    #[error("conflicting Code pins for owner {owner:?}, revision {version:?}")]
    ConflictingCodeTreeInput {
        owner: MetadataOwnerId,
        version: CodeTreeVersion,
    },
    #[error("Code graph image for owner {owner:?}, revision {version:?} is invalid: {error:?}")]
    InvalidCodeGraph {
        owner: MetadataOwnerId,
        version: CodeTreeVersion,
        error: Box<CodeGraphImageError>,
    },
    #[error("captured Code bindings belong to semantic store {actual:?}, expected {expected:?}")]
    CaptureStoreMismatch {
        expected: SemanticStoreOwnerId,
        actual: SemanticStoreOwnerId,
    },
    #[error(
        "Type_Info {id:?} of owner {owner:?} describes semantic store {actual:?}, expected {expected:?}"
    )]
    ReflectionStoreMismatch {
        owner: MetadataOwnerId,
        id: TypeInfoId,
        expected: SemanticStoreOwnerId,
        actual: SemanticStoreOwnerId,
    },
    #[error("TypeInfo {id:?} is missing from owner {owner:?}")]
    MissingTypeInfo {
        owner: MetadataOwnerId,
        id: TypeInfoId,
    },
    #[error("published Type_Info graph for {0:?} is missing")]
    MissingPublishedTypeInfo(TypeInfoId),
    #[error("conflicting published Type_Info graphs contain {0:?}")]
    ConflictingPublishedTypeInfo(TypeInfoId),
    #[error("declared Preload record `{record}` required to encode Type_Info {id:?} is missing")]
    MissingTypeInfoLayout { id: TypeInfoId, record: String },
    #[error("published Type_Info {0:?} has no matching original source receipt")]
    InvalidPublishedTypeInfoSource(TypeInfoId),
    #[error("TypeInfo for semantic type {} is missing from owner {owner:?}", .source_type.0)]
    MissingTypeInfoForType {
        owner: MetadataOwnerId,
        source_type: TypeId,
    },
    #[error("boxing instruction {} lacks its selected Type_Info", .0.0)]
    MissingBoxDescriptor(crate::InstId),
    #[error("boxing instruction {} does not select the Type_Info of its actual payload ({descriptor:?})", .instruction.0)]
    InvalidBoxDescriptor {
        descriptor: ConstId,
        instruction: crate::InstId,
    },
    #[error("TypeInfo for Any witness type {} is missing from owner {owner:?}", .witness.0)]
    MissingTypeInfoForAny {
        owner: MetadataOwnerId,
        witness: TypeId,
    },
    #[error("TypeInfo {id:?} from owner {owner:?} is not demanded")]
    UndemandedTypeInfo {
        owner: MetadataOwnerId,
        id: TypeInfoId,
    },
    #[error("published Type_Info {0:?} is not demanded")]
    UndemandedPublishedTypeInfo(TypeInfoId),
    #[error("{}", invalid_type_info(*.owner, *.id, .error))]
    InvalidTypeInfo {
        owner: MetadataOwnerId,
        id: TypeInfoId,
        error: Box<TypeInfoError>,
    },
    #[error("CodeTree revision {version:?} is missing from owner {owner:?}")]
    MissingCodeTree {
        owner: MetadataOwnerId,
        version: CodeTreeVersion,
    },
    #[error("CodeTree revision {version:?} from owner {owner:?} is not demanded")]
    UndemandedCodeTree {
        owner: MetadataOwnerId,
        version: CodeTreeVersion,
    },
    #[error(
        "CodeTree handle for owner {owner:?}, revision {version:?} points at invalid node {node:?}"
    )]
    InvalidCodeAnchor {
        owner: MetadataOwnerId,
        version: CodeTreeVersion,
        node: CodeNodeId,
    },
    #[error("semantic image belongs to a different universe")]
    WrongUniverse {
        expected: SemanticUniverseId,
        actual: SemanticUniverseId,
    },
    #[error("semantic image target does not match")]
    WrongTarget,
    #[error("execution metadata owner mismatch: image has {expected:?}, requested {actual:?}")]
    WrongExecutionOwner {
        expected: MetadataOwnerId,
        actual: MetadataOwnerId,
    },
}

fn invalid_type_info(owner: MetadataOwnerId, id: TypeInfoId, error: &TypeInfoError) -> String {
    match error {
        TypeInfoError::Layout(error) => error.message(),
        _ => format!("TypeInfo {id:?} from owner {owner:?} is invalid: {error:?}"),
    }
}

pub(super) fn frozen_error(function: &Function, error: FrozenSemanticImageError) -> VerifyError {
    match error {
        FrozenSemanticImageError::MissingType(id)
        | FrozenSemanticImageError::UndemandedType(id) => VerifyError {
            body: None,
            function: Some(function.signature),
            kind: VerifyErrorKind::TypeShape {
                type_id: id,
                definition: None,
                reason: VerifyTypeShapeReason::Missing,
            },
        },
        FrozenSemanticImageError::MissingConstant(id)
        | FrozenSemanticImageError::UndemandedConstant(id) => VerifyError {
            body: None,
            function: Some(function.signature),
            kind: VerifyErrorKind::Constant {
                constant: id,
                expected: None,
                actual: None,
                label: super::VerifyConstantLabel::Constant,
                reason: VerifyConstantReason::Missing,
            },
        },
        FrozenSemanticImageError::MissingAggregate(id)
        | FrozenSemanticImageError::UndemandedAggregate(id) => VerifyError {
            body: None,
            function: Some(function.signature),
            kind: VerifyErrorKind::TypeShape {
                type_id: TypeId(0),
                definition: Some(id),
                reason: VerifyTypeShapeReason::AggregateMissing,
            },
        },
        FrozenSemanticImageError::UnfinalizedEnumValues(id) => VerifyError {
            body: None,
            function: Some(function.signature),
            kind: VerifyErrorKind::TypeShape {
                type_id: TypeId(0),
                definition: Some(id),
                reason: VerifyTypeShapeReason::AggregateNotFinalized,
            },
        },
        FrozenSemanticImageError::UnresolvedAggregateMemberType { aggregate, member } => {
            VerifyError {
                body: None,
                function: Some(function.signature),
                kind: VerifyErrorKind::Context {
                    label: format!(
                        "aggregate {} member `{member}` has a type pending instance completion",
                        aggregate.0
                    ),
                    source: Box::new(VerifyError {
                        body: None,
                        function: Some(function.signature),
                        kind: VerifyErrorKind::TypeShape {
                            type_id: TypeId(0),
                            definition: Some(aggregate),
                            reason: VerifyTypeShapeReason::Unresolved,
                        },
                    }),
                },
            }
        },
        FrozenSemanticImageError::MissingTypeInfo { owner, id }
        | FrozenSemanticImageError::UndemandedTypeInfo { owner, id } => VerifyError {
            body: None,
            function: Some(function.signature),
            kind: VerifyErrorKind::TypeInfo {
                owner: Some(owner),
                id: Some(id),
                reason: VerifyTypeInfoReason::OwnerMissing,
            },
        },
        FrozenSemanticImageError::UndemandedPublishedTypeInfo(id) => VerifyError {
            body: None,
            function: Some(function.signature),
            kind: VerifyErrorKind::TypeInfo {
                owner: None,
                id: Some(id),
                reason: VerifyTypeInfoReason::OwnerMissing,
            },
        },
        FrozenSemanticImageError::MissingTypeInfoForType {
            owner,
            source_type: source,
        } => VerifyError {
            body: None,
            function: Some(function.signature),
            kind: VerifyErrorKind::Context {
                label: format!("TypeInfo for semantic type {}", source.0),
                source: Box::new(VerifyError {
                    body: None,
                    function: Some(function.signature),
                    kind: VerifyErrorKind::TypeInfo {
                        owner: Some(owner),
                        id: None,
                        reason: VerifyTypeInfoReason::OwnerMissing,
                    },
                }),
            },
        },
        FrozenSemanticImageError::MissingTypeInfoForAny { owner, witness } => VerifyError {
            body: None,
            function: Some(function.signature),
            kind: VerifyErrorKind::TypeInfo {
                owner: Some(owner),
                id: None,
                reason: VerifyTypeInfoReason::WitnessMissing { witness },
            },
        },
        FrozenSemanticImageError::MissingCodeTree { owner, version }
        | FrozenSemanticImageError::UndemandedCodeTree { owner, version } => VerifyError {
            body: None,
            function: Some(function.signature),
            kind: VerifyErrorKind::Context {
                label: format!("CodeTree owner {owner:?}, revision {version:?}"),
                source: Box::new(VerifyError {
                    body: None,
                    function: Some(function.signature),
                    kind: VerifyErrorKind::TypeInfo {
                        owner: Some(owner),
                        id: None,
                        reason: VerifyTypeInfoReason::OwnerMissing,
                    },
                }),
            },
        },
        _other => VerifyError {
            body: None,
            function: Some(function.signature),
            kind: VerifyErrorKind::Context {
                label: "frozen semantic image".into(),
                source: Box::new(VerifyError {
                    body: None,
                    function: Some(function.signature),
                    kind: VerifyErrorKind::TypeInfo {
                        owner: None,
                        id: None,
                        reason: VerifyTypeInfoReason::OwnerMissing,
                    },
                }),
            },
        },
    }
}
