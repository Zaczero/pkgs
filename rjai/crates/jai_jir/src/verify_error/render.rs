//! English rendering of verifier diagnostics.

use super::*;

impl std::fmt::Display for VerifyError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(failure) = self.layout_failure() {
            return formatter.write_str(&jai_semantic_model::render_layout_failure(&failure.cause));
        }
        formatter.write_str(&render_verify_kind(&self.kind))
    }
}

fn render_verify_kind(kind: &VerifyErrorKind) -> String {
    match kind {
        VerifyErrorKind::Layout(failure) => {
            jai_semantic_model::render_layout_failure(&failure.cause)
        },
        VerifyErrorKind::FunctionMissingSignature => "function has no declared signature".into(),
        VerifyErrorKind::FunctionMissingEntryBlock => "function has no entry block".into(),
        VerifyErrorKind::BlockUnstableId { actual, .. } => {
            format!("block {} has unstable id", actual)
        },
        VerifyErrorKind::BlockMissingTerminator { block } => {
            format!("block {} has no terminator", block.0)
        },
        VerifyErrorKind::BlockParameterDefinitionMismatch { block, value } => format!(
            "block {} parameter %v{} disagrees with its value definition",
            block.0, value.0
        ),
        VerifyErrorKind::BlockMissingParameter { block, value } => format!(
            "block {} references missing parameter %v{}",
            block.0, value.0
        ),
        VerifyErrorKind::ValueUnstableId {
            expected, actual, ..
        } => format!("value {} has unstable id", actual.max(expected)),
        VerifyErrorKind::ValueUnknownParameterBlock { value, .. } => {
            format!("value %v{} has unknown parameter block", value.0)
        },
        VerifyErrorKind::ValueUnknownDefiningInstruction { value, .. } => {
            format!("value %v{} has unknown defining instruction", value.0)
        },
        VerifyErrorKind::OriginalValueNotByValue { place, .. } => {
            format!(
                "original value root %{} permits only by-value reads",
                place.0
            )
        },
        VerifyErrorKind::BinderObservationNonInput { place, .. } => {
            format!("place %{} is not a binder input root", place.0)
        },
        VerifyErrorKind::PlaceInvalidId { place } => format!("place %{} has invalid id", place.0),
        VerifyErrorKind::PlaceInvalidStorageRoot { place, .. } => {
            format!("place %{} has an invalid storage root", place.0)
        },
        VerifyErrorKind::PlaceInvalidAlignment { place, .. } => {
            format!("place %{} has invalid alignment", place.0)
        },
        VerifyErrorKind::PlaceAlignmentMismatch {
            place,
            expected,
            actual,
        } => format!(
            "place %{} records alignment {}, but its declaration requires {}",
            place.0, actual, expected
        ),
        VerifyErrorKind::PlaceAddressSpaceMismatch {
            place,
            expected,
            actual,
        } => format!(
            "place %{} has address space {}, but its root requires {}",
            place.0,
            address_space_name(*actual),
            address_space_name(*expected)
        ),
        VerifyErrorKind::InstructionMissingFromBlock { block, instruction } => format!(
            "block {} references missing instruction {}",
            block.0, instruction.0
        ),
        VerifyErrorKind::InstructionDuplicateBlock { instruction } => {
            format!("instruction {} appears in multiple blocks", instruction.0)
        },
        VerifyErrorKind::InstructionUnstableId { actual, .. } => {
            format!("instruction {} has unstable id", actual)
        },
        VerifyErrorKind::InstructionUnowned { instruction } => {
            format!("instruction {} is not owned by a block", instruction.0)
        },
        VerifyErrorKind::InstructionResultDefinitionMismatch {
            instruction,
            result,
        } => format!(
            "instruction {} result %v{} has an inconsistent definition",
            instruction.0, result.0
        ),
        VerifyErrorKind::DispatchNonDirect { instruction } => format!(
            "dispatch metadata names non-direct call instruction {}",
            instruction.0
        ),
        VerifyErrorKind::DispatchMissingInstruction { instruction } => format!(
            "dispatch metadata names missing instruction {}",
            instruction.0
        ),
        VerifyErrorKind::CallOriginNonCall { instruction } => format!(
            "call-origin metadata names non-call instruction {}",
            instruction.0
        ),
        VerifyErrorKind::CallOriginMissingInstruction { instruction } => format!(
            "call-origin metadata names missing instruction {}",
            instruction.0
        ),
        VerifyErrorKind::RuntimeCompileTimeOperation => {
            "runtime function contains a compile-time-only operation".into()
        },
        VerifyErrorKind::CompileTimeValueEscape { value } => {
            format!("compile-time-only value %v{} escapes runtime JIR", value.0)
        },
        VerifyErrorKind::TrapMissingSource { block } => {
            format!("trap in block {} has no source span", block.0)
        },
        VerifyErrorKind::DebugParameterIncomingValueNotEntryParameter { value } => format!(
            "debug parameter incoming value %v{} is not a parameter of the entry block",
            value.0
        ),
        VerifyErrorKind::DebugBreakMissingSource { instruction } => {
            format!(
                "debug break instruction {} has no source span",
                instruction.0
            )
        },
        VerifyErrorKind::DebugScopeUnstableId {
            expected, actual, ..
        } => format!(
            "debug scope {} has unstable id; expected {}",
            actual, expected
        ),
        VerifyErrorKind::DebugScopeDuplicateId { scope } => {
            format!("debug scope id {} is duplicated", scope.0)
        },
        VerifyErrorKind::DebugScopeMissingReference {
            source,
            edge,
            target,
            location,
        } => format!(
            "debug {}{} references missing scope {} at {}",
            source.map_or_else(String::new, |scope| format!("scope {} ", scope.0)),
            edge.label().replace(' ', "-"),
            target.0,
            render_location(*location)
        ),
        VerifyErrorKind::DebugScopeOwnerWrongKind {
            source,
            edge,
            target,
            location,
        } => format!(
            "debug {}{} references scope {} that is not an expansion at {}",
            source.map_or_else(String::new, |scope| format!("scope {} ", scope.0)),
            edge.label().replace(' ', "-"),
            target.0,
            render_location(*location)
        ),
        VerifyErrorKind::DebugScopeCycle {
            scope,
            edge,
            location,
        } => format!(
            "debug scope {} participates in a {} cycle at {}",
            scope.0,
            edge.label().replace(' ', "-"),
            render_location(*location)
        ),
        VerifyErrorKind::DebugSourceMapMissingInstruction { instruction } => format!(
            "debug source map references missing instruction {}",
            instruction.0
        ),
        VerifyErrorKind::CapabilityMissing {
            location,
            capability,
        } => format!(
            "{} at {} is not permitted by the selected capability set",
            capability.name(),
            render_location(*location)
        ),
        VerifyErrorKind::StageMismatch { caller, callee } => format!(
            "call from %sig{} to %sig{} crosses runtime and compile-time stages",
            caller.0, callee.0
        ),
        VerifyErrorKind::CallGraphKeyMismatch { key, function } => format!(
            "call-graph map key {} does not match function signature {}",
            key.0, function.0
        ),
        VerifyErrorKind::ExecutableGraph { message } => {
            format!("invalid executable graph: {message}")
        },
        VerifyErrorKind::UnresolvedType { location, type_id } => format!(
            "unresolved type {} at {} reaches certified JIR",
            type_id.0,
            render_location(*location)
        ),
        VerifyErrorKind::UninitializedPlace { instruction, place } => format!(
            "instruction {} reads uninitialized place %{}",
            instruction.0, place.0
        ),
        VerifyErrorKind::MissingValue { value, context } => {
            format!("{context} references missing value %v{}", value.0)
        },
        VerifyErrorKind::NonRuntimeValue { value, context } => {
            format!("{context} must reference a runtime value %v{}", value.0)
        },
        VerifyErrorKind::MissingPlace { place, context } => {
            format!("{context} references missing place %{}", place.0)
        },
        VerifyErrorKind::CountMismatch {
            location,
            label,
            expected,
            actual,
        } => format!(
            "{} at {} has wrong count (expected {}, got {})",
            label,
            render_location(*location),
            expected,
            actual
        ),
        VerifyErrorKind::TypeMismatch {
            location,
            label,
            expected,
            actual,
        } => format!(
            "{} at {} has incompatible types (expected {:?}, got {:?})",
            label,
            render_location(*location),
            expected,
            actual
        ),
        VerifyErrorKind::Descriptor {
            instruction,
            operation,
            ..
        } => descriptor_message(*instruction, *operation),
        VerifyErrorKind::Constant {
            constant,
            label,
            reason,
            expected,
            actual,
        } => format!(
            "{} {}: {}",
            constant_label_name(*label),
            constant,
            render_constant_reason(reason, *expected, *actual)
        ),
        VerifyErrorKind::Context { label, source } => {
            format!("{label}: {}", render_verify_kind(&source.kind))
        },
        VerifyErrorKind::Projection {
            place,
            kind,
            field,
            reason,
            expected_offset,
            expected_size,
            actual_offset,
            actual_size,
            expected_type,
            actual_type,
        } => render_projection(
            *place,
            *kind,
            field.as_deref(),
            *reason,
            *expected_offset,
            *expected_size,
            *actual_offset,
            *actual_size,
            *expected_type,
            *actual_type,
        ),
        VerifyErrorKind::TypeShape {
            type_id,
            definition,
            reason,
        } => render_type_shape(*type_id, *definition, *reason),
        VerifyErrorKind::TypeInfo { owner, id, reason } => render_type_info(*owner, *id, reason),
        VerifyErrorKind::Effect {
            block,
            reason,
            expected,
            actual,
            value,
        } => render_effect(*block, *reason, *expected, *actual, *value),
        VerifyErrorKind::UnknownSignature {
            location,
            signature,
        } => format!(
            "unknown signature {} at {}",
            signature.0,
            render_location(*location)
        ),
        VerifyErrorKind::UnregisteredConstant {
            instruction,
            constant,
        } => format!(
            "constant instruction {} references an unregistered constant {}",
            instruction.0, constant
        ),
        VerifyErrorKind::CallContextPresence { instruction } => format!(
            "call {} hidden context disagrees with signature",
            instruction.0
        ),
        VerifyErrorKind::EmptyRawBytes { instruction } => {
            format!("raw-bytes instruction {} is empty", instruction.0)
        },
        VerifyErrorKind::UnknownSuccessor { from, to } => {
            format!("block {} branches to unknown block {}", from.0, to.0)
        },
        VerifyErrorKind::RuntimeForbiddenTerminator => {
            "runtime function contains suspend or non-native host effects".into()
        },
        VerifyErrorKind::InlineAsm {
            instruction,
            name,
            reason,
        } => render_inline_asm(*instruction, name.as_deref(), reason),
        VerifyErrorKind::ValueDominance { value, reason } => match reason {
            VerifyDominanceReason::UsedBeforeDefinition => {
                format!("value %v{} is used before its definition", value.0)
            },
            VerifyDominanceReason::NotInnermostTemporary
            | VerifyDominanceReason::TemporaryJoinMismatch
            | VerifyDominanceReason::UnreleasedTemporary
            | VerifyDominanceReason::ExpiredTemporary => {
                format!("value %v{} {}", value.0, dominance_reason_name(*reason))
            },
            VerifyDominanceReason::DoesNotDominate => {
                format!("value %v{} does not dominate its use", value.0)
            },
        },
    }
}

fn render_location(location: VerifyLocation) -> String {
    match location {
        VerifyLocation::Function => "function".into(),
        VerifyLocation::Block(block) => format!("block {}", block.0),
        VerifyLocation::Instruction(instruction) => format!("instruction {}", instruction.0),
        VerifyLocation::Edge { from, to } => format!("edge {} -> {}", from.0, to.0),
    }
}

fn descriptor_message(instruction: InstId, operation: VerifyDescriptorOperation) -> String {
    let operation = descriptor_operation_name(operation);
    let detail = match operation {
        "array-count place" => "place is not String, fixed array, ArrayView, or ResizableArray",
        "array-count result" => "result is not an integer count type",
        "array-data place" => "place is not a fixed array, ArrayView, or ResizableArray",
        "array-data result" => "result is not a typed pointer to the exact element type",
        "array-view source" => "source is not a fixed array",
        "array-view result" => "result is not an ArrayView",
        "array-view elements" => "source and result elements differ",
        "array-view result type" => "result disagrees with view type",
        "array-view-array source" => "source is not array-like",
        "array-view-array offset" => "offset is not the exact int type",
        "array-view-array count" => "count is not the exact int type",
        "array-view-array result" => "result is not an ArrayView",
        "array-view-array elements" => "source and result elements differ",
        "array-view-array result type" => "result disagrees with view type",
        "array-view-data pointer" => "data is not a typed pointer",
        "array-view-data count" => "count is not the exact int type",
        "array-view-data result" => "result is not an ArrayView",
        "array-view-data elements" => "pointer and result elements differ",
        "array-view-data result type" => "result disagrees with view type",
        "string-data place" => "place is not a String",
        "string-data result" => "result is not a typed u8 pointer",
        "string-from-data pointer" => "data is not a typed u8 pointer",
        "string-from-data count" => "count is not the exact int type",
        "string-from-data result" => "result is not the exact String type",
        _ => "has an invalid descriptor type",
    };
    let operation = operation
        .split_once(' ')
        .map_or(operation, |(operation, _)| operation);
    format!("{operation} instruction {} {detail}", instruction.0)
}

fn render_constant_reason(
    reason: &VerifyConstantReason,
    expected: Option<TypeId>,
    actual: Option<TypeId>,
) -> String {
    match reason {
        VerifyConstantReason::Missing => "registered constant is missing".into(),
        VerifyConstantReason::Cyclic => "constant tree is cyclic".into(),
        VerifyConstantReason::TypeDisagree => {
            format!("type {:?} disagrees with JIR type {:?}", actual, expected)
        },
        VerifyConstantReason::Storage(error) => error.to_string(),
        VerifyConstantReason::LeafMismatch => {
            format!("constant leaf does not match type {:?}", expected)
        },
        VerifyConstantReason::IntegerOutOfRange {
            value,
            minimum,
            maximum,
        } => format!("integer constant {value} is outside [{minimum}, {maximum}]"),
        VerifyConstantReason::CharacterOutOfRange => {
            "character constant is outside the target integer domain".into()
        },
        VerifyConstantReason::EscapedError => {
            "error/unknown constant escaped semantic validation".into()
        },
        VerifyConstantReason::Field {
            name,
            index,
            reason,
        } => render_constant_field(name.as_deref(), *index, *reason),
        VerifyConstantReason::Union { name, reason } => {
            render_constant_union(name.as_deref(), *reason)
        },
        VerifyConstantReason::ArrayDescriptor(reason) => render_array_descriptor(*reason),
        VerifyConstantReason::AnyNonAny => "Any constant has a non-Any JIR type".into(),
    }
}

fn render_constant_field(
    name: Option<&str>,
    index: Option<u64>,
    reason: VerifyConstantFieldReason,
) -> String {
    match (reason, name, index) {
        (VerifyConstantFieldReason::Unknown, Some(name), _) => {
            format!("struct field `{name}` is unknown or duplicated")
        },
        (VerifyConstantFieldReason::Duplicate, Some(name), _) => {
            format!("struct field `{name}` is unknown or duplicated")
        },
        (VerifyConstantFieldReason::OutOfRangeOrDuplicate, _, Some(index)) => {
            format!("fixed-array field index {index} is outside or duplicated")
        },
        (VerifyConstantFieldReason::NotIndex, Some(name), _) => {
            format!("fixed-array field `{name}` is not an index")
        },
        (VerifyConstantFieldReason::ExtraPositional, ..) => {
            "fixed-array has more positional fields than elements".into()
        },
        (reason, name, index) => format!(
            "constant field {} {:?} {:?}",
            constant_field_reason_name(reason),
            name,
            index
        ),
    }
}

fn render_constant_union(name: Option<&str>, reason: VerifyConstantUnionReason) -> String {
    match (reason, name) {
        (VerifyConstantUnionReason::Duplicate, Some(name)) => {
            format!("union field `{name}` is duplicated")
        },
        (VerifyConstantUnionReason::Unknown, Some(name)) => {
            format!("union field `{name}` is unknown")
        },
        (VerifyConstantUnionReason::MultiplePayloads, _) => {
            "union constant contains more than one payload member".into()
        },
        (VerifyConstantUnionReason::PayloadTagDisagree, Some(name)) => {
            format!("union payload `{name}` disagrees with its tag")
        },
        (VerifyConstantUnionReason::NonAggregateType, _) => {
            "aggregate constant has a non-aggregate JIR type".into()
        },
        (reason, name) => format!(
            "union constant {} {:?}",
            constant_union_reason_name(reason),
            name
        ),
    }
}

fn render_array_descriptor(reason: VerifyArrayDescriptorReason) -> String {
    match reason {
        VerifyArrayDescriptorReason::TypeDisagree => {
            "array descriptor type disagrees with JIR type".into()
        },
        VerifyArrayDescriptorReason::NonArrayType => {
            "array descriptor constant has a non-array JIR type".into()
        },
        VerifyArrayDescriptorReason::CountNegative => "array descriptor count is negative".into(),
        VerifyArrayDescriptorReason::CapacityNegative => {
            "array descriptor capacity is negative".into()
        },
        VerifyArrayDescriptorReason::CountExceedsCapacity => {
            "array descriptor count exceeds capacity".into()
        },
        VerifyArrayDescriptorReason::ViewHasCapacity => {
            "array view descriptor must not carry capacity".into()
        },
        VerifyArrayDescriptorReason::MissingCapacity => {
            "resizable array descriptor is missing capacity".into()
        },
        VerifyArrayDescriptorReason::NullRequiresZero => {
            "null array descriptor data requires zero count and zero capacity".into()
        },
        VerifyArrayDescriptorReason::CountExceedsStorage => {
            "array descriptor count exceeds materialized backing storage".into()
        },
        VerifyArrayDescriptorReason::ElementIndex => {
            "array descriptor data has an out-of-range or duplicate element".into()
        },
        VerifyArrayDescriptorReason::WrongElement => {
            "array descriptor data aggregate has the wrong element type".into()
        },
        VerifyArrayDescriptorReason::NotStorage => {
            "array descriptor data is neither element storage nor a pointer".into()
        },
        VerifyArrayDescriptorReason::DataMissing => "array descriptor data is missing".into(),
        VerifyArrayDescriptorReason::CountTooLarge => {
            "array descriptor count is too large to validate materialized data".into()
        },
        VerifyArrayDescriptorReason::BackingTooLarge => {
            "array descriptor backing array is too large".into()
        },
        VerifyArrayDescriptorReason::NonIndexField => {
            "array descriptor data has a non-index field".into()
        },
    }
}

fn render_projection(
    place: PlaceId,
    kind: VerifyProjectionKind,
    field: Option<&str>,
    reason: VerifyProjectionReason,
    expected_offset: Option<u64>,
    expected_size: Option<u64>,
    actual_offset: Option<u64>,
    actual_size: Option<u64>,
    expected_type: Option<TypeId>,
    actual_type: Option<TypeId>,
) -> String {
    match (kind, reason) {
        (
            VerifyProjectionKind::Member | VerifyProjectionKind::Tag,
            VerifyProjectionReason::LayoutMismatch,
        ) => {
            let field = field.unwrap_or("?");
            format!(
                "{} projection {field} has target layout offset/size {}/{} but carries {}/{}",
                projection_kind_name(kind),
                expected_offset.unwrap_or(0),
                expected_size.unwrap_or(0),
                actual_offset.unwrap_or(0),
                actual_size.unwrap_or(0)
            )
        },
        (VerifyProjectionKind::Member, VerifyProjectionReason::MissingLayout) => format!(
            "member projection `{}` has no target layout",
            field.unwrap_or("?")
        ),
        (VerifyProjectionKind::Index, VerifyProjectionReason::LayoutMismatch) => format!(
            "index projection %{} element type disagrees with its array (expected {:?}, got {:?})",
            place.0, expected_type, actual_type
        ),
        (VerifyProjectionKind::Index, VerifyProjectionReason::InvalidElementSize) => format!(
            "index projection has invalid element layout size {}",
            actual_size.unwrap_or(0)
        ),
        (VerifyProjectionKind::Dereference, VerifyProjectionReason::PointeeMismatch) => format!(
            "dereference projection %{} pointee type disagrees with its pointer (expected {:?}, got {:?})",
            place.0, expected_type, actual_type
        ),
        (VerifyProjectionKind::Member, VerifyProjectionReason::UnionTagUnmatched) => format!(
            "projection union tag has no matching tagged union at place %{}",
            place.0
        ),
        _ => format!(
            "{} projection %{} {}",
            projection_kind_name(kind),
            place.0,
            projection_reason_name(reason)
        ),
    }
}

fn render_type_shape(
    type_id: TypeId,
    definition: Option<AggregateId>,
    reason: VerifyTypeShapeReason,
) -> String {
    match reason {
        VerifyTypeShapeReason::Missing => format!("type {} is missing", type_id.0),
        VerifyTypeShapeReason::Unresolved => format!("type {} is unresolved", type_id.0),
        VerifyTypeShapeReason::CyclicDistinct => format!(
            "type {} is cyclic through distinct underlying types",
            type_id.0
        ),
        VerifyTypeShapeReason::AggregateMissing => format!(
            "aggregate definition {} is missing",
            definition
                .map(|definition| definition.0)
                .unwrap_or(type_id.0)
        ),
        VerifyTypeShapeReason::AggregateNotFinalized => format!(
            "aggregate definition {} is not finalized",
            definition
                .map(|definition| definition.0)
                .unwrap_or(type_id.0)
        ),
        VerifyTypeShapeReason::AggregateNotPublished => format!(
            "aggregate definition {} is not published",
            definition
                .map(|definition| definition.0)
                .unwrap_or(type_id.0)
        ),
    }
}

fn render_type_info(
    owner: Option<MetadataOwnerId>,
    id: Option<TypeInfoId>,
    reason: &VerifyTypeInfoReason,
) -> String {
    let owner = owner.map(|owner| format!("{owner:?}"));
    let id = id.map(|id| id.to_string());
    match reason {
        VerifyTypeInfoReason::OwnerMissing => match (id, owner) {
            (Some(id), Some(owner)) => {
                format!("TypeInfo {id} owner {owner} is not in the demanded resolver")
            },
            (Some(id), None) => format!("TypeInfo {id} owner is not in the demanded resolver"),
            (None, Some(owner)) => {
                format!("TypeInfo owner {owner} is not in the demanded resolver")
            },
            (None, None) => "TypeInfo owner is not in the demanded resolver".into(),
        },
        VerifyTypeInfoReason::RecordMissing => match (id, owner) {
            (Some(id), Some(owner)) => format!("TypeInfo {id} is missing from owner {owner}"),
            (Some(id), None) => format!("TypeInfo {id} is missing"),
            (None, Some(owner)) => format!("TypeInfo is missing from owner {owner}"),
            (None, None) => "TypeInfo record is missing".into(),
        },
        VerifyTypeInfoReason::WitnessOwnerRequired => {
            "Any witness TypeInfo requires a constructing execution owner".into()
        },
        VerifyTypeInfoReason::WitnessMissing { witness } => match owner {
            Some(owner) => format!(
                "Any witness type {} has no TypeInfo record in execution owner {owner}",
                witness.0
            ),
            None => format!(
                "Any witness type {} has no TypeInfo record in the execution owner",
                witness.0
            ),
        },
        VerifyTypeInfoReason::Record(TypeInfoError::Layout(error)) => error.message(),
        VerifyTypeInfoReason::Record(error) => match id {
            Some(id) => format!("TypeInfo record {id}: {error:?}"),
            None => format!("TypeInfo record: {error:?}"),
        },
        VerifyTypeInfoReason::SourceTypeMissing { source } => match id {
            Some(id) => format!("record {id} references missing source type {}", source.0),
            None => format!("TypeInfo references missing source type {}", source.0),
        },
        VerifyTypeInfoReason::ChildMissing { child } => match id {
            Some(id) => format!("record {id} references missing TypeInfo {child}"),
            None => format!("TypeInfo references missing TypeInfo {child}"),
        },
        VerifyTypeInfoReason::EnumSourceNotAggregate { source } => match id {
            Some(id) => format!(
                "record {id} has enum metadata for non-enum source type {}",
                source.0
            ),
            None => format!("enum metadata for non-enum source type {}", source.0),
        },
        VerifyTypeInfoReason::EnumValueCount { expected, actual } => {
            format!("enum TypeInfo has the wrong value count (expected {expected}, got {actual})")
        },
        VerifyTypeInfoReason::EnumNoUnderlying { source, definition } => format!(
            "enum type {} aggregate {} has no underlying type",
            source.0, definition.0
        ),
        VerifyTypeInfoReason::TaggedNonAggregate { source } => format!(
            "tagged TypeInfo bindings have non-aggregate source type {}",
            source.0
        ),
        VerifyTypeInfoReason::TaggedNotPublished { source, definition } => format!(
            "tagged aggregate definition {} for type {} is not published",
            definition.0, source.0
        ),
        VerifyTypeInfoReason::TaggedNoTag { source, definition } => format!(
            "tagged aggregate {} for type {} has no tag definition",
            definition.0, source.0
        ),
        VerifyTypeInfoReason::TaggedUnknownMember {
            source,
            definition,
            member,
        } => format!(
            "TypeInfo tagged binding `{member}` is not a member of aggregate {} (type {})",
            definition.0, source.0
        ),
        VerifyTypeInfoReason::TaggedMissingMemberTag {
            source,
            definition,
            member,
        } => format!(
            "TypeInfo tagged binding `{member}` on aggregate {} (type {}) has no member tag",
            definition.0, source.0
        ),
        VerifyTypeInfoReason::StructMemberHasUnion {
            source,
            definition,
            member,
        } => format!(
            "struct member `{member}` of aggregate {} (type {}) has union metadata",
            definition.0, source.0
        ),
        VerifyTypeInfoReason::NonUnionHasTag { source, definition } => format!(
            "non-union aggregate {} (type {}) has union tag metadata",
            definition.0, source.0
        ),
        VerifyTypeInfoReason::ParameterDefaultUntyped {
            source,
            definition,
            name,
        } => format!(
            "aggregate {} parameter `{name}` for type {} has a default but no type",
            definition.0, source.0
        ),
        VerifyTypeInfoReason::EmbeddedConstant { expected, reason } => match id {
            Some(id) => format!(
                "TypeInfo {id} embedded constant: {}",
                render_constant_reason(reason, Some(*expected), None)
            ),
            None => format!(
                "TypeInfo embedded constant: {}",
                render_constant_reason(reason, Some(*expected), None)
            ),
        },
    }
}

fn render_effect(
    block: BlockId,
    reason: VerifyEffectReason,
    expected: Option<usize>,
    actual: Option<usize>,
    value: Option<ValueId>,
) -> String {
    match reason {
        VerifyEffectReason::MissingResult => {
            format!("host effect in block {} requires a result edge", block.0)
        },
        VerifyEffectReason::AdditionalWithoutPrimary => format!(
            "host effect in block {} has additional results without a primary result",
            block.0
        ),
        VerifyEffectReason::ResultCount => format!(
            "host effect in block {} has more results than resume parameters (expected {}, got {})",
            block.0,
            expected.unwrap_or(0),
            actual.unwrap_or(0)
        ),
        VerifyEffectReason::ResultMismatch => format!(
            "host effect result %v{} must match the final resume parameters",
            value.map(|value| value.0).unwrap_or(0)
        ),
    }
}

fn render_inline_asm(
    instruction: InstId,
    name: Option<&str>,
    reason: &VerifyInlineAsmReason,
) -> String {
    match (reason, name) {
        (VerifyInlineAsmReason::EmptyBody, _) => {
            format!("inline asm {} has an empty body range", instruction.0)
        },
        (VerifyInlineAsmReason::ClobberEscapesBody, _) => {
            format!("inline asm {} clobber escapes its body", instruction.0)
        },
        (VerifyInlineAsmReason::WritebackResultCount, _) => {
            "inline asm writeback destination count does not match instruction results".into()
        },
        (VerifyInlineAsmReason::BindingRegisterClass, Some(name)) => {
            format!("inline asm binding `{name}` uses a fixed register from the wrong class")
        },
        (VerifyInlineAsmReason::PinEscapesBody, Some(name)) => {
            format!("inline asm pin `{name}` escapes its body")
        },
        (VerifyInlineAsmReason::PinMissingBinding, Some(name)) => {
            format!("inline asm pin `{name}` has no matching binding")
        },
        (VerifyInlineAsmReason::PinRegisterClass, Some(name)) => {
            format!("inline asm pin `{name}` uses a fixed register from the wrong class")
        },
        (VerifyInlineAsmReason::StatementEscapesBody, _) => {
            format!("inline asm {} statement escapes its body", instruction.0)
        },
        (VerifyInlineAsmReason::OperandEscapesStatement, _) => {
            format!("inline asm {} operand escapes its statement", instruction.0)
        },
        (VerifyInlineAsmReason::PinEscapesOperand, _) => {
            format!("inline asm {} pin escapes its operand", instruction.0)
        },
        (VerifyInlineAsmReason::MissingInstructionPlan, _) => {
            format!(
                "inline asm {} instruction has no selected plan",
                instruction.0
            )
        },
        (VerifyInlineAsmReason::BindingExtent, Some(name)) => {
            format!("inline asm binding `{name}` has an invalid storage extent")
        },
        (VerifyInlineAsmReason::BindingExtent, _) => {
            format!(
                "inline asm {} binding has an invalid storage extent",
                instruction.0
            )
        },
        (VerifyInlineAsmReason::BindingMissingIncoming, Some(name)) => {
            format!("inline asm binding `{name}` is read without an incoming value")
        },
        (VerifyInlineAsmReason::BindingMissingIncoming, _) => {
            format!(
                "inline asm {} binding is read without an incoming value",
                instruction.0
            )
        },
        (VerifyInlineAsmReason::BindingInputMismatch, Some(name)) => {
            format!("inline asm binding `{name}` does not match its ordered input value")
        },
        (VerifyInlineAsmReason::BindingInputMismatch, _) => {
            "inline asm input values do not match its source bindings in order".into()
        },
        (VerifyInlineAsmReason::SourceBindingMissingWriteback, Some(name)) => {
            format!("inline asm source binding `{name}` is written without writeback")
        },
        (VerifyInlineAsmReason::SourceBindingMissingWriteback, _) => {
            "inline asm writes a source binding without writeback".into()
        },
        (VerifyInlineAsmReason::PlanOnNonInstruction, _) => {
            format!(
                "inline asm {} non-instruction statement has a selected plan",
                instruction.0
            )
        },
        (VerifyInlineAsmReason::PlanBindingSlot, _) => {
            format!(
                "inline asm {} plan refers to a missing binding slot",
                instruction.0
            )
        },
        (VerifyInlineAsmReason::PlanConstraint, Some(name)) => {
            format!("inline asm plan has an invalid register constraint for `{name}`")
        },
        (VerifyInlineAsmReason::PlanConstraint, _) => {
            format!(
                "inline asm {} plan has an invalid register constraint",
                instruction.0
            )
        },
        (reason, name) => format!(
            "inline asm {} {} {:?}",
            instruction.0,
            inline_asm_reason_name(reason),
            name
        ),
    }
}
