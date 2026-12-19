//! Structured diagnostic arguments and the operation names they carry.

use super::*;

pub(super) fn push_optional_count(
    arguments: &mut Vec<DiagnosticArgument>,
    label: &'static str,
    value: Option<u64>,
) {
    if let Some(value) = value {
        arguments.push(DiagnosticArgument::operation(label));
        arguments.push(DiagnosticArgument::count(value));
    }
}

pub(super) fn location_arguments(location: VerifyLocation) -> Vec<DiagnosticArgument> {
    match location {
        VerifyLocation::Function => Vec::new(),
        VerifyLocation::Block(block) => vec![DiagnosticArgument::count(u64::from(block.0))],
        VerifyLocation::Instruction(instruction) => {
            vec![DiagnosticArgument::count(u64::from(instruction.0))]
        },
        VerifyLocation::Edge { from, to } => vec![
            DiagnosticArgument::count(u64::from(from.0)),
            DiagnosticArgument::count(u64::from(to.0)),
        ],
    }
}

pub(super) fn verify_identity_kind(kind: &VerifyErrorKind) -> jai_base::DiagnosticIdentityKind {
    match kind {
        VerifyErrorKind::OriginalValueNotByValue { .. }
        | VerifyErrorKind::BinderObservationNonInput { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyOriginalValueNotByValue
        },
        VerifyErrorKind::Layout(failure) => failure.cause.identity_kind(),
        VerifyErrorKind::FunctionMissingSignature => {
            jai_base::DiagnosticIdentityKind::JirVerifyFunctionMissingSignature
        },
        VerifyErrorKind::FunctionMissingEntryBlock => {
            jai_base::DiagnosticIdentityKind::JirVerifyFunctionMissingEntryBlock
        },
        VerifyErrorKind::BlockUnstableId { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyBlockUnstableId
        },
        VerifyErrorKind::BlockMissingTerminator { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyBlockMissingTerminator
        },
        VerifyErrorKind::BlockParameterDefinitionMismatch { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyBlockParameterDefinitionMismatch
        },
        VerifyErrorKind::BlockMissingParameter { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyBlockMissingParameter
        },
        VerifyErrorKind::ValueUnstableId { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyValueUnstableId
        },
        VerifyErrorKind::ValueUnknownParameterBlock { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyValueUnknownParameterBlock
        },
        VerifyErrorKind::ValueUnknownDefiningInstruction { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyValueUnknownDefiningInstruction
        },
        VerifyErrorKind::PlaceInvalidId { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyPlaceInvalidId
        },
        VerifyErrorKind::PlaceInvalidStorageRoot { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyPlaceInvalidStorageRoot
        },
        VerifyErrorKind::PlaceInvalidAlignment { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyPlaceInvalidAlignment
        },
        VerifyErrorKind::PlaceAlignmentMismatch { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyPlaceAlignmentMismatch
        },
        VerifyErrorKind::PlaceAddressSpaceMismatch { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyPlaceAddressSpaceMismatch
        },
        VerifyErrorKind::InstructionMissingFromBlock { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyInstructionMissingFromBlock
        },
        VerifyErrorKind::InstructionDuplicateBlock { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyInstructionDuplicateBlock
        },
        VerifyErrorKind::InstructionUnstableId { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyInstructionUnstableId
        },
        VerifyErrorKind::InstructionUnowned { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyInstructionUnowned
        },
        VerifyErrorKind::InstructionResultDefinitionMismatch { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyInstructionResultDefinitionMismatch
        },
        VerifyErrorKind::DispatchNonDirect { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyDispatchNonDirect
        },
        VerifyErrorKind::DispatchMissingInstruction { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyDispatchMissingInstruction
        },
        VerifyErrorKind::CallOriginNonCall { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyCallOriginNonCall
        },
        VerifyErrorKind::CallOriginMissingInstruction { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyCallOriginMissingInstruction
        },
        VerifyErrorKind::RuntimeCompileTimeOperation => {
            jai_base::DiagnosticIdentityKind::JirVerifyRuntimeCompileTimeOperation
        },
        VerifyErrorKind::CompileTimeValueEscape { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyCompileTimeValueEscape
        },
        VerifyErrorKind::TrapMissingSource { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyTrapMissingSource
        },
        VerifyErrorKind::CapabilityMissing { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyCapabilityMissing
        },
        VerifyErrorKind::StageMismatch { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyStageMismatch
        },
        VerifyErrorKind::CallGraphKeyMismatch { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyCallGraphKeyMismatch
        },
        VerifyErrorKind::ExecutableGraph { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyExecutableGraph
        },
        VerifyErrorKind::UnresolvedType { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyUnresolvedType
        },
        VerifyErrorKind::UninitializedPlace { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyUninitializedPlace
        },
        VerifyErrorKind::MissingValue { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyMissingValue
        },
        VerifyErrorKind::NonRuntimeValue { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyNonRuntimeValue
        },
        VerifyErrorKind::MissingPlace { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyMissingPlace
        },
        VerifyErrorKind::CountMismatch { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyCountMismatch
        },
        VerifyErrorKind::TypeMismatch { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyTypeMismatch
        },
        VerifyErrorKind::Descriptor { .. } => jai_base::DiagnosticIdentityKind::JirVerifyDescriptor,
        VerifyErrorKind::Constant { .. } => jai_base::DiagnosticIdentityKind::JirVerifyConstant,
        VerifyErrorKind::Context { source, .. } => verify_identity_kind(&source.kind),
        VerifyErrorKind::Projection { .. } => jai_base::DiagnosticIdentityKind::JirVerifyProjection,
        VerifyErrorKind::TypeShape { .. } => jai_base::DiagnosticIdentityKind::JirVerifyTypeShape,
        VerifyErrorKind::TypeInfo { .. } => jai_base::DiagnosticIdentityKind::JirVerifyTypeInfo,
        VerifyErrorKind::Effect { .. } => jai_base::DiagnosticIdentityKind::JirVerifyEffect,
        VerifyErrorKind::UnknownSignature { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyUnknownSignature
        },
        VerifyErrorKind::UnregisteredConstant { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyUnregisteredConstant
        },
        VerifyErrorKind::CallContextPresence { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyCallContextPresence
        },
        VerifyErrorKind::EmptyRawBytes { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyEmptyRawBytes
        },
        VerifyErrorKind::UnknownSuccessor { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyUnknownSuccessor
        },
        VerifyErrorKind::RuntimeForbiddenTerminator => {
            jai_base::DiagnosticIdentityKind::JirVerifyRuntimeForbiddenTerminator
        },
        VerifyErrorKind::InlineAsm { .. } => jai_base::DiagnosticIdentityKind::JirVerifyInlineAsm,
        VerifyErrorKind::ValueDominance { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyValueDominance
        },
        VerifyErrorKind::DebugBreakMissingSource { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyDebugBreakMissingSource
        },
        VerifyErrorKind::DebugParameterIncomingValueNotEntryParameter { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyDebugParameterIncomingValueNotEntryParameter
        },
        VerifyErrorKind::DebugScopeUnstableId { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyDebugScopeUnstableId
        },
        VerifyErrorKind::DebugScopeDuplicateId { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyDebugScopeDuplicateId
        },
        VerifyErrorKind::DebugScopeMissingReference { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyDebugScopeMissingReference
        },
        VerifyErrorKind::DebugScopeOwnerWrongKind { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyDebugScopeOwnerWrongKind
        },
        VerifyErrorKind::DebugScopeCycle { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyDebugScopeCycle
        },
        VerifyErrorKind::DebugSourceMapMissingInstruction { .. } => {
            jai_base::DiagnosticIdentityKind::JirVerifyDebugSourceMapMissingInstruction
        },
    }
}

pub(super) fn descriptor_operation_name(operation: VerifyDescriptorOperation) -> &'static str {
    match operation {
        VerifyDescriptorOperation::ArrayCountPlace => "array-count place",
        VerifyDescriptorOperation::ArrayCountResult => "array-count result",
        VerifyDescriptorOperation::ArrayDataPlace => "array-data place",
        VerifyDescriptorOperation::ArrayDataResult => "array-data result",
        VerifyDescriptorOperation::ArrayViewSource => "array-view source",
        VerifyDescriptorOperation::ArrayViewResult => "array-view result",
        VerifyDescriptorOperation::ArrayViewElements => "array-view elements",
        VerifyDescriptorOperation::ArrayViewResultType => "array-view result type",
        VerifyDescriptorOperation::ArrayViewArraySource => "array-view-array source",
        VerifyDescriptorOperation::ArrayViewArrayOffset => "array-view-array offset",
        VerifyDescriptorOperation::ArrayViewArrayCount => "array-view-array count",
        VerifyDescriptorOperation::ArrayViewArrayResult => "array-view-array result",
        VerifyDescriptorOperation::ArrayViewArrayElements => "array-view-array elements",
        VerifyDescriptorOperation::ArrayViewArrayResultType => "array-view-array result type",
        VerifyDescriptorOperation::ArrayViewDataPointer => "array-view-data pointer",
        VerifyDescriptorOperation::ArrayViewDataCount => "array-view-data count",
        VerifyDescriptorOperation::ArrayViewDataResult => "array-view-data result",
        VerifyDescriptorOperation::ArrayViewDataElements => "array-view-data elements",
        VerifyDescriptorOperation::ArrayViewDataResultType => "array-view-data result type",
        VerifyDescriptorOperation::StringDataPlace => "string-data place",
        VerifyDescriptorOperation::StringDataResult => "string-data result",
        VerifyDescriptorOperation::StringFromDataPointer => "string-from-data pointer",
        VerifyDescriptorOperation::StringFromDataCount => "string-from-data count",
        VerifyDescriptorOperation::StringFromDataResult => "string-from-data result",
    }
}

pub(super) fn address_space_name(address_space: AddressSpace) -> &'static str {
    match address_space {
        AddressSpace::Generic => "generic",
        AddressSpace::Stack => "stack",
        AddressSpace::Global => "global",
        AddressSpace::External => "external",
        AddressSpace::DataImage => "data image",
    }
}

pub(super) fn constant_label_name(label: VerifyConstantLabel) -> &'static str {
    match label {
        VerifyConstantLabel::Constant => "constant",
        VerifyConstantLabel::ProjectionUnionTag => "projection union tag",
    }
}

pub(super) fn constant_reason_arguments(reason: &VerifyConstantReason) -> Vec<DiagnosticArgument> {
    match reason {
        VerifyConstantReason::Field {
            name,
            index,
            reason,
        } => {
            let mut arguments = vec![DiagnosticArgument::operation(constant_field_reason_name(
                *reason,
            ))];
            if let Some(name) = name {
                arguments.push(DiagnosticArgument::name(name.clone()));
            }
            if let Some(index) = index {
                arguments.push(DiagnosticArgument::count(*index));
            }
            arguments
        },
        VerifyConstantReason::Union { name, reason } => {
            let mut arguments = vec![DiagnosticArgument::operation(constant_union_reason_name(
                *reason,
            ))];
            if let Some(name) = name {
                arguments.push(DiagnosticArgument::name(name.clone()));
            }
            arguments
        },
        VerifyConstantReason::ArrayDescriptor(reason) => vec![DiagnosticArgument::operation(
            array_descriptor_reason_name(*reason),
        )],
        VerifyConstantReason::Storage(error) => vec![
            DiagnosticArgument::operation("storage"),
            DiagnosticArgument::text(error.to_string()),
        ],
        VerifyConstantReason::IntegerOutOfRange {
            value,
            minimum,
            maximum,
        } => vec![
            DiagnosticArgument::text(value.clone()),
            DiagnosticArgument::text(minimum.clone()),
            DiagnosticArgument::text(maximum.clone()),
        ],
        _ => vec![DiagnosticArgument::operation(constant_reason_name(reason))],
    }
}

fn constant_reason_name(reason: &VerifyConstantReason) -> &'static str {
    match reason {
        VerifyConstantReason::Missing => "missing",
        VerifyConstantReason::Cyclic => "cyclic",
        VerifyConstantReason::TypeDisagree => "type disagree",
        VerifyConstantReason::Storage(_) => "storage",
        VerifyConstantReason::LeafMismatch => "leaf mismatch",
        VerifyConstantReason::IntegerOutOfRange { .. } => "integer out of range",
        VerifyConstantReason::CharacterOutOfRange => "character out of range",
        VerifyConstantReason::EscapedError => "escaped error",
        VerifyConstantReason::Field { .. } => "field",
        VerifyConstantReason::Union { .. } => "union",
        VerifyConstantReason::ArrayDescriptor(_) => "array descriptor",
        VerifyConstantReason::AnyNonAny => "any non-any",
    }
}

pub(super) fn constant_field_reason_name(reason: VerifyConstantFieldReason) -> &'static str {
    match reason {
        VerifyConstantFieldReason::Unknown => "unknown",
        VerifyConstantFieldReason::Duplicate => "duplicate",
        VerifyConstantFieldReason::OutOfRangeOrDuplicate => "outside or duplicated",
        VerifyConstantFieldReason::NotIndex => "not an index",
        VerifyConstantFieldReason::ExtraPositional => "extra positional",
    }
}

pub(super) fn constant_union_reason_name(reason: VerifyConstantUnionReason) -> &'static str {
    match reason {
        VerifyConstantUnionReason::Duplicate => "duplicate",
        VerifyConstantUnionReason::Unknown => "unknown",
        VerifyConstantUnionReason::MultiplePayloads => "multiple payloads",
        VerifyConstantUnionReason::PayloadTagDisagree => "payload tag disagree",
        VerifyConstantUnionReason::NonAggregateType => "non-aggregate type",
    }
}

fn array_descriptor_reason_name(reason: VerifyArrayDescriptorReason) -> &'static str {
    match reason {
        VerifyArrayDescriptorReason::TypeDisagree => "type disagree",
        VerifyArrayDescriptorReason::NonArrayType => "non-array type",
        VerifyArrayDescriptorReason::CountNegative => "count negative",
        VerifyArrayDescriptorReason::CapacityNegative => "capacity negative",
        VerifyArrayDescriptorReason::CountExceedsCapacity => "count exceeds capacity",
        VerifyArrayDescriptorReason::ViewHasCapacity => "view has capacity",
        VerifyArrayDescriptorReason::MissingCapacity => "missing capacity",
        VerifyArrayDescriptorReason::NullRequiresZero => "null requires zero",
        VerifyArrayDescriptorReason::CountExceedsStorage => "count exceeds storage",
        VerifyArrayDescriptorReason::ElementIndex => "element index",
        VerifyArrayDescriptorReason::WrongElement => "wrong element",
        VerifyArrayDescriptorReason::NotStorage => "not storage",
        VerifyArrayDescriptorReason::DataMissing => "data missing",
        VerifyArrayDescriptorReason::CountTooLarge => "count too large",
        VerifyArrayDescriptorReason::BackingTooLarge => "backing too large",
        VerifyArrayDescriptorReason::NonIndexField => "non-index field",
    }
}

pub(super) fn projection_kind_name(kind: VerifyProjectionKind) -> &'static str {
    match kind {
        VerifyProjectionKind::Member => "member",
        VerifyProjectionKind::Tag => "tag",
        VerifyProjectionKind::Index => "index",
        VerifyProjectionKind::Dereference => "dereference",
    }
}

pub(super) fn projection_reason_name(reason: VerifyProjectionReason) -> &'static str {
    match reason {
        VerifyProjectionReason::LayoutMismatch => "layout mismatch",
        VerifyProjectionReason::MissingLayout => "missing layout",
        VerifyProjectionReason::InvalidElementSize => "invalid element size",
        VerifyProjectionReason::PointeeMismatch => "pointee mismatch",
        VerifyProjectionReason::UnionTagUnmatched => "union tag unmatched",
    }
}

fn layout_error_arguments(error: &LayoutError) -> Vec<DiagnosticArgument> {
    match error {
        LayoutError::Demand { error, .. }
        | LayoutError::InType { error, .. }
        | LayoutError::InMember { error, .. } => layout_error_arguments(error),
        LayoutError::ErrorType(_) => vec![DiagnosticArgument::operation("source error")],
        LayoutError::TypeNestingLimit => vec![DiagnosticArgument::operation("type nesting limit")],
        LayoutError::MissingType(type_id) => vec![
            DiagnosticArgument::operation("missing type"),
            DiagnosticArgument::count(u64::from(type_id.0)),
        ],
        LayoutError::MissingAggregate(name) => vec![
            DiagnosticArgument::operation("missing aggregate"),
            DiagnosticArgument::name(name.clone()),
        ],
        LayoutError::UnsupportedType(name) => vec![
            DiagnosticArgument::operation("unsupported type"),
            DiagnosticArgument::name(name.clone()),
        ],
        LayoutError::RecursiveType(name) => vec![
            DiagnosticArgument::operation("recursive type"),
            DiagnosticArgument::count(u64::from(name.0)),
        ],
        LayoutError::Overflow(name) => vec![
            DiagnosticArgument::operation("overflow"),
            DiagnosticArgument::name(name.clone()),
        ],
        LayoutError::InvalidAlignment(align) => vec![
            DiagnosticArgument::operation("invalid alignment"),
            DiagnosticArgument::count(*align),
        ],
        LayoutError::MisalignedPlacement {
            member,
            offset,
            alignment,
        } => vec![
            DiagnosticArgument::operation("misaligned placement"),
            DiagnosticArgument::name(member.clone()),
            DiagnosticArgument::count(*offset),
            DiagnosticArgument::count(*alignment),
        ],
        LayoutError::UnresolvedPlacement(member) => vec![
            DiagnosticArgument::operation("unresolved source placement"),
            DiagnosticArgument::name(member.clone()),
        ],
        LayoutError::UnauthorizedOverlap { member, other } => vec![
            DiagnosticArgument::operation("unauthorized overlap"),
            DiagnosticArgument::name(member.clone()),
            DiagnosticArgument::name(other.clone()),
        ],
        LayoutError::OverlayOutOfBounds {
            member,
            offset,
            size,
            storage_size,
        } => vec![
            DiagnosticArgument::operation("overlay out of bounds"),
            DiagnosticArgument::name(member.clone()),
            DiagnosticArgument::count(*offset),
            DiagnosticArgument::count(*size),
            DiagnosticArgument::count(*storage_size),
        ],
        LayoutError::PlacementOutOfBounds(error) => vec![
            DiagnosticArgument::operation("placement out of bounds"),
            DiagnosticArgument::name(error.member.clone()),
            DiagnosticArgument::name(error.owner.clone()),
            DiagnosticArgument::count(error.offset),
            DiagnosticArgument::count(error.size),
            DiagnosticArgument::count(error.owner_size),
        ],
        LayoutError::ContextExtentExceeded { needed, reserved } => vec![
            DiagnosticArgument::operation("Context extent exceeded"),
            DiagnosticArgument::count(*needed),
            DiagnosticArgument::count(*reserved),
        ],
    }
}

pub(super) fn type_shape_reason_name(reason: VerifyTypeShapeReason) -> &'static str {
    match reason {
        VerifyTypeShapeReason::Missing => "missing",
        VerifyTypeShapeReason::Unresolved => "unresolved",
        VerifyTypeShapeReason::CyclicDistinct => "cyclic distinct",
        VerifyTypeShapeReason::AggregateMissing => "aggregate missing",
        VerifyTypeShapeReason::AggregateNotFinalized => "not finalized",
        VerifyTypeShapeReason::AggregateNotPublished => "not published",
    }
}

pub(super) fn type_info_reason_name(reason: &VerifyTypeInfoReason) -> &'static str {
    match reason {
        VerifyTypeInfoReason::OwnerMissing => "owner missing",
        VerifyTypeInfoReason::RecordMissing => "record missing",
        VerifyTypeInfoReason::WitnessOwnerRequired => "witness owner required",
        VerifyTypeInfoReason::WitnessMissing { .. } => "witness missing",
        VerifyTypeInfoReason::Record(_) => "record",
        VerifyTypeInfoReason::SourceTypeMissing { .. } => "source type missing",
        VerifyTypeInfoReason::ChildMissing { .. } => "child missing",
        VerifyTypeInfoReason::EnumSourceNotAggregate { .. } => "enum source not aggregate",
        VerifyTypeInfoReason::EnumValueCount { .. } => "enum value count",
        VerifyTypeInfoReason::EnumNoUnderlying { .. } => "enum no underlying",
        VerifyTypeInfoReason::TaggedNonAggregate { .. } => "tagged non-aggregate",
        VerifyTypeInfoReason::TaggedNotPublished { .. } => "tagged not published",
        VerifyTypeInfoReason::TaggedNoTag { .. } => "tagged no tag",
        VerifyTypeInfoReason::TaggedUnknownMember { .. } => "tagged unknown member",
        VerifyTypeInfoReason::TaggedMissingMemberTag { .. } => "tagged missing member tag",
        VerifyTypeInfoReason::StructMemberHasUnion { .. } => "struct member has union",
        VerifyTypeInfoReason::NonUnionHasTag { .. } => "non-union has tag",
        VerifyTypeInfoReason::ParameterDefaultUntyped { .. } => "parameter default untyped",
        VerifyTypeInfoReason::EmbeddedConstant { .. } => "embedded constant",
    }
}

pub(super) fn type_info_reason_arguments(reason: &VerifyTypeInfoReason) -> Vec<DiagnosticArgument> {
    match reason {
        VerifyTypeInfoReason::WitnessMissing { witness } => {
            vec![DiagnosticArgument::count(u64::from(witness.0))]
        },
        VerifyTypeInfoReason::Record(error) => type_info_error_arguments(error),
        VerifyTypeInfoReason::SourceTypeMissing { source }
        | VerifyTypeInfoReason::EnumSourceNotAggregate { source }
        | VerifyTypeInfoReason::TaggedNonAggregate { source } => {
            vec![DiagnosticArgument::count(u64::from(source.0))]
        },
        VerifyTypeInfoReason::ChildMissing { child } => {
            vec![DiagnosticArgument::count(u64::from(child.payload()))]
        },
        VerifyTypeInfoReason::EnumValueCount { expected, actual } => vec![
            DiagnosticArgument::count(*expected as u64),
            DiagnosticArgument::count(*actual as u64),
        ],
        VerifyTypeInfoReason::EnumNoUnderlying { source, definition }
        | VerifyTypeInfoReason::TaggedNotPublished { source, definition }
        | VerifyTypeInfoReason::TaggedNoTag { source, definition }
        | VerifyTypeInfoReason::NonUnionHasTag { source, definition } => {
            vec![
                DiagnosticArgument::count(u64::from(source.0)),
                DiagnosticArgument::count(u64::from(definition.0)),
            ]
        },
        VerifyTypeInfoReason::TaggedUnknownMember {
            source,
            definition,
            member,
        }
        | VerifyTypeInfoReason::TaggedMissingMemberTag {
            source,
            definition,
            member,
        }
        | VerifyTypeInfoReason::StructMemberHasUnion {
            source,
            definition,
            member,
        }
        | VerifyTypeInfoReason::ParameterDefaultUntyped {
            source,
            definition,
            name: member,
        } => {
            vec![
                DiagnosticArgument::count(u64::from(source.0)),
                DiagnosticArgument::count(u64::from(definition.0)),
                DiagnosticArgument::name(member.clone()),
            ]
        },
        VerifyTypeInfoReason::EmbeddedConstant { expected, reason } => {
            let mut arguments = vec![DiagnosticArgument::count(u64::from(expected.0))];
            arguments.extend(constant_reason_arguments(reason));
            arguments
        },
        _ => Vec::new(),
    }
}

fn type_info_error_arguments(error: &TypeInfoError) -> Vec<DiagnosticArgument> {
    match error {
        TypeInfoError::StackExhausted => {
            vec![DiagnosticArgument::operation("compiler stack exhausted")]
        },
        TypeInfoError::DifferentSourceOwner { .. } => {
            vec![DiagnosticArgument::operation("different source owner")]
        },
        TypeInfoError::MissingRecord(id) => vec![
            DiagnosticArgument::operation("missing record"),
            DiagnosticArgument::count(u64::from(id.payload())),
        ],
        TypeInfoError::InvalidAlignment { id, align } => vec![
            DiagnosticArgument::operation("invalid alignment"),
            DiagnosticArgument::count(u64::from(id.payload())),
            DiagnosticArgument::count(*align),
        ],
        TypeInfoError::NonCanonicalId { expected, actual } => vec![
            DiagnosticArgument::operation("non-canonical id"),
            DiagnosticArgument::count(u64::from(expected.payload())),
            DiagnosticArgument::count(u64::from(actual.payload())),
        ],
        TypeInfoError::MissingReference { id, reference } => vec![
            DiagnosticArgument::operation("missing reference"),
            DiagnosticArgument::count(u64::from(id.payload())),
            DiagnosticArgument::count(u64::from(reference.payload())),
        ],
        TypeInfoError::MissingType(type_id) => vec![
            DiagnosticArgument::operation("missing type"),
            DiagnosticArgument::count(u64::from(type_id.0)),
        ],
        TypeInfoError::MissingAggregate(name) => vec![
            DiagnosticArgument::operation("missing aggregate"),
            DiagnosticArgument::name(name.clone()),
        ],
        TypeInfoError::MissingFlagSchema {
            declaration,
            nested,
        } => vec![
            DiagnosticArgument::operation("missing aggregate"),
            DiagnosticArgument::name(match nested {
                Some(nested) => format!("{declaration}.{nested}"),
                None => (*declaration).into(),
            }),
        ],
        TypeInfoError::MissingSelectedAssociatedDeclaration(detail) => vec![
            DiagnosticArgument::operation("missing selected associated declaration"),
            DiagnosticArgument::count(u64::from(detail.aggregate_type.0)),
            DiagnosticArgument::count(u64::from(detail.aggregate.0)),
            DiagnosticArgument::count(u64::from(detail.member.ordinal)),
            DiagnosticArgument::count(u64::from(detail.source.declaration.0)),
            DiagnosticArgument::count(u64::from(detail.instance.is_some())),
        ],
        TypeInfoError::AssociatedConstantStorage(detail) => vec![
            DiagnosticArgument::operation("associated constant storage"),
            DiagnosticArgument::name(detail.name.clone()),
            DiagnosticArgument::name(detail.reason.clone()),
        ],
        TypeInfoError::MissingEnumValue(name) => vec![
            DiagnosticArgument::operation("missing enum value"),
            DiagnosticArgument::name(name.clone()),
        ],
        TypeInfoError::UnsupportedType(name) => vec![
            DiagnosticArgument::operation("unsupported type"),
            DiagnosticArgument::name(name.clone()),
        ],
        TypeInfoError::Layout(error) => {
            let mut arguments = vec![DiagnosticArgument::operation("layout")];
            arguments.extend(layout_error_arguments(error));
            arguments
        },
        TypeInfoError::InvalidatedInputs(_) => {
            vec![DiagnosticArgument::operation("invalidated inputs")]
        },
    }
}

pub(super) fn effect_reason_name(reason: VerifyEffectReason) -> &'static str {
    match reason {
        VerifyEffectReason::MissingResult => "missing result",
        VerifyEffectReason::AdditionalWithoutPrimary => "additional without primary",
        VerifyEffectReason::ResultCount => "result count",
        VerifyEffectReason::ResultMismatch => "result mismatch",
    }
}

pub(super) fn inline_asm_reason_name(reason: &VerifyInlineAsmReason) -> &'static str {
    match reason {
        VerifyInlineAsmReason::EmptyBody => "empty body",
        VerifyInlineAsmReason::ClobberEscapesBody => "clobber escapes body",
        VerifyInlineAsmReason::WritebackResultCount => "writeback result count",
        VerifyInlineAsmReason::BindingRegisterClass => "binding register class",
        VerifyInlineAsmReason::PinEscapesBody => "pin escapes body",
        VerifyInlineAsmReason::PinMissingBinding => "pin missing binding",
        VerifyInlineAsmReason::PinRegisterClass => "pin register class",
        VerifyInlineAsmReason::StatementEscapesBody => "statement escapes body",
        VerifyInlineAsmReason::OperandEscapesStatement => "operand escapes statement",
        VerifyInlineAsmReason::PinEscapesOperand => "pin escapes operand",
        VerifyInlineAsmReason::MissingInstructionPlan => "missing instruction plan",
        VerifyInlineAsmReason::BindingExtent => "binding extent",
        VerifyInlineAsmReason::BindingMissingIncoming => "binding missing incoming value",
        VerifyInlineAsmReason::BindingInputMismatch => "binding input mismatch",
        VerifyInlineAsmReason::SourceBindingMissingWriteback => "source binding missing writeback",
        VerifyInlineAsmReason::PlanOnNonInstruction => "plan on non-instruction",
        VerifyInlineAsmReason::PlanBindingSlot => "plan binding slot",
        VerifyInlineAsmReason::PlanConstraint => "plan constraint",
    }
}

pub(super) fn dominance_reason_name(reason: VerifyDominanceReason) -> &'static str {
    match reason {
        VerifyDominanceReason::UsedBeforeDefinition => "used before definition",
        VerifyDominanceReason::DoesNotDominate => "does not dominate",
        VerifyDominanceReason::NotInnermostTemporary => "is not the innermost live temporary",
        VerifyDominanceReason::TemporaryJoinMismatch => {
            "has inconsistent temporary lifetime on incoming edges"
        },
        VerifyDominanceReason::UnreleasedTemporary => "is still reserved at return",
        VerifyDominanceReason::ExpiredTemporary => "is used outside its temporary lifetime",
    }
}
