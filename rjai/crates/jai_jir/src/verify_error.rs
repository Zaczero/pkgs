//! Verifier diagnostics: typed error kinds, identities and structured arguments.

use super::*;

mod arguments;
use arguments::{
    address_space_name, constant_field_reason_name, constant_label_name, constant_reason_arguments,
    constant_union_reason_name, descriptor_operation_name, dominance_reason_name,
    effect_reason_name, inline_asm_reason_name, location_arguments, projection_kind_name,
    projection_reason_name, push_optional_count, type_info_reason_arguments, type_info_reason_name,
    type_shape_reason_name, verify_identity_kind,
};
mod render;

/// The semantic location attached to a verifier fact. IDs stay in the error
/// instead of being recovered from the prose at a later boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VerifyLocation {
    Function,
    Block(BlockId),
    Instruction(InstId),
    Edge { from: BlockId, to: BlockId },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VerifyDebugEdge {
    LexicalParent,
    ScopeOwner,
    InlineOriginScope,
    InlineOriginOwner,
    SourceMapScope,
    SourceMapOwner,
    TerminatorScope,
    TerminatorOwner,
    VariableScope,
    VariableOwner,
}

impl VerifyDebugEdge {
    fn label(self) -> &'static str {
        match self {
            Self::LexicalParent => "lexical parent",
            Self::ScopeOwner => "scope owner",
            Self::InlineOriginScope => "inline origin scope",
            Self::InlineOriginOwner => "inline origin owner",
            Self::SourceMapScope => "source map scope",
            Self::SourceMapOwner => "source map owner",
            Self::TerminatorScope => "terminator scope",
            Self::TerminatorOwner => "terminator owner",
            Self::VariableScope => "variable scope",
            Self::VariableOwner => "variable owner",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VerifyDescriptorOperation {
    ArrayCountPlace,
    ArrayCountResult,
    ArrayDataPlace,
    ArrayDataResult,
    ArrayViewSource,
    ArrayViewResult,
    ArrayViewElements,
    ArrayViewResultType,
    ArrayViewArraySource,
    ArrayViewArrayOffset,
    ArrayViewArrayCount,
    ArrayViewArrayResult,
    ArrayViewArrayElements,
    ArrayViewArrayResultType,
    ArrayViewDataPointer,
    ArrayViewDataCount,
    ArrayViewDataResult,
    ArrayViewDataElements,
    ArrayViewDataResultType,
    StringDataPlace,
    StringDataResult,
    StringFromDataPointer,
    StringFromDataCount,
    StringFromDataResult,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VerifyProjectionKind {
    Member,
    Tag,
    Index,
    Dereference,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VerifyProjectionReason {
    LayoutMismatch,
    MissingLayout,
    InvalidElementSize,
    PointeeMismatch,
    UnionTagUnmatched,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VerifyConstantLabel {
    Constant,
    ProjectionUnionTag,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VerifyConstantFieldReason {
    Unknown,
    Duplicate,
    OutOfRangeOrDuplicate,
    NotIndex,
    ExtraPositional,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VerifyConstantUnionReason {
    Duplicate,
    Unknown,
    MultiplePayloads,
    PayloadTagDisagree,
    NonAggregateType,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VerifyArrayDescriptorReason {
    TypeDisagree,
    NonArrayType,
    CountNegative,
    CapacityNegative,
    CountExceedsCapacity,
    ViewHasCapacity,
    MissingCapacity,
    NullRequiresZero,
    CountExceedsStorage,
    ElementIndex,
    WrongElement,
    NotStorage,
    DataMissing,
    CountTooLarge,
    BackingTooLarge,
    NonIndexField,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VerifyConstantReason {
    Missing,
    Cyclic,
    TypeDisagree,
    /// A typed constant's retained storage failed validation.
    Storage(jai_semantic_model::ConstantStorageError),
    LeafMismatch,
    IntegerOutOfRange {
        value: String,
        minimum: String,
        maximum: String,
    },
    CharacterOutOfRange,
    EscapedError,
    Field {
        name: Option<String>,
        index: Option<u64>,
        reason: VerifyConstantFieldReason,
    },
    Union {
        name: Option<String>,
        reason: VerifyConstantUnionReason,
    },
    ArrayDescriptor(VerifyArrayDescriptorReason),
    AnyNonAny,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VerifyTypeShapeReason {
    Missing,
    Unresolved,
    CyclicDistinct,
    AggregateMissing,
    AggregateNotFinalized,
    AggregateNotPublished,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VerifyTypeInfoReason {
    OwnerMissing,
    RecordMissing,
    WitnessOwnerRequired,
    WitnessMissing {
        witness: TypeId,
    },
    Record(TypeInfoError),
    SourceTypeMissing {
        source: TypeId,
    },
    ChildMissing {
        child: TypeInfoId,
    },
    EnumSourceNotAggregate {
        source: TypeId,
    },
    EnumValueCount {
        expected: usize,
        actual: usize,
    },
    EnumNoUnderlying {
        source: TypeId,
        definition: AggregateId,
    },
    TaggedNonAggregate {
        source: TypeId,
    },
    TaggedNotPublished {
        source: TypeId,
        definition: AggregateId,
    },
    TaggedNoTag {
        source: TypeId,
        definition: AggregateId,
    },
    TaggedUnknownMember {
        source: TypeId,
        definition: AggregateId,
        member: String,
    },
    TaggedMissingMemberTag {
        source: TypeId,
        definition: AggregateId,
        member: String,
    },
    StructMemberHasUnion {
        source: TypeId,
        definition: AggregateId,
        member: String,
    },
    NonUnionHasTag {
        source: TypeId,
        definition: AggregateId,
    },
    ParameterDefaultUntyped {
        source: TypeId,
        definition: AggregateId,
        name: String,
    },
    EmbeddedConstant {
        expected: TypeId,
        reason: VerifyConstantReason,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VerifyEffectReason {
    MissingResult,
    AdditionalWithoutPrimary,
    ResultCount,
    ResultMismatch,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VerifyInlineAsmReason {
    EmptyBody,
    ClobberEscapesBody,
    WritebackResultCount,
    BindingRegisterClass,
    PinEscapesBody,
    PinMissingBinding,
    PinRegisterClass,
    StatementEscapesBody,
    OperandEscapesStatement,
    PinEscapesOperand,
    MissingInstructionPlan,
    BindingExtent,
    BindingMissingIncoming,
    BindingInputMismatch,
    SourceBindingMissingWriteback,
    PlanOnNonInstruction,
    PlanBindingSlot,
    PlanConstraint,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VerifyDominanceReason {
    UsedBeforeDefinition,
    DoesNotDominate,
    NotInnermostTemporary,
    TemporaryJoinMismatch,
    UnreleasedTemporary,
    ExpiredTemporary,
}

/// Bounded verifier facts. Each variant is a stable invariant identity; prose
/// is derived at the renderer and is never recovered by later layers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VerifyErrorKind {
    BinderObservationNonInput {
        place: PlaceId,
        instruction: InstId,
    },
    OriginalValueNotByValue {
        place: PlaceId,
        instruction: InstId,
    },
    Layout(jai_semantic_model::LayoutFailure),
    FunctionMissingSignature,
    FunctionMissingEntryBlock,
    BlockUnstableId {
        block: BlockId,
        expected: u32,
        actual: u32,
    },
    BlockMissingTerminator {
        block: BlockId,
    },
    BlockParameterDefinitionMismatch {
        block: BlockId,
        value: ValueId,
    },
    BlockMissingParameter {
        block: BlockId,
        value: ValueId,
    },
    ValueUnstableId {
        value: ValueId,
        expected: u32,
        actual: u32,
    },
    ValueUnknownParameterBlock {
        value: ValueId,
        block: BlockId,
    },
    ValueUnknownDefiningInstruction {
        value: ValueId,
        instruction: InstId,
    },
    PlaceInvalidId {
        place: PlaceId,
    },
    PlaceInvalidStorageRoot {
        place: PlaceId,
        root: PlaceId,
    },
    PlaceInvalidAlignment {
        place: PlaceId,
        alignment: u32,
    },
    PlaceAlignmentMismatch {
        place: PlaceId,
        expected: u64,
        actual: u32,
    },
    PlaceAddressSpaceMismatch {
        place: PlaceId,
        expected: AddressSpace,
        actual: AddressSpace,
    },
    InstructionMissingFromBlock {
        block: BlockId,
        instruction: InstId,
    },
    InstructionDuplicateBlock {
        instruction: InstId,
    },
    InstructionUnstableId {
        instruction: InstId,
        expected: u32,
        actual: u32,
    },
    InstructionUnowned {
        instruction: InstId,
    },
    InstructionResultDefinitionMismatch {
        instruction: InstId,
        result: ValueId,
    },
    DispatchNonDirect {
        instruction: InstId,
    },
    DispatchMissingInstruction {
        instruction: InstId,
    },
    CallOriginNonCall {
        instruction: InstId,
    },
    CallOriginMissingInstruction {
        instruction: InstId,
    },
    RuntimeCompileTimeOperation,
    CompileTimeValueEscape {
        value: ValueId,
    },
    TrapMissingSource {
        block: BlockId,
    },
    DebugParameterIncomingValueNotEntryParameter {
        value: ValueId,
    },
    DebugScopeUnstableId {
        scope: DebugScopeId,
        expected: u32,
        actual: u32,
    },
    DebugScopeDuplicateId {
        scope: DebugScopeId,
    },
    DebugScopeMissingReference {
        source: Option<DebugScopeId>,
        edge: VerifyDebugEdge,
        target: DebugScopeId,
        location: VerifyLocation,
    },
    DebugScopeOwnerWrongKind {
        source: Option<DebugScopeId>,
        edge: VerifyDebugEdge,
        target: DebugScopeId,
        location: VerifyLocation,
    },
    DebugScopeCycle {
        scope: DebugScopeId,
        edge: VerifyDebugEdge,
        location: VerifyLocation,
    },
    DebugSourceMapMissingInstruction {
        instruction: InstId,
    },
    DebugBreakMissingSource {
        instruction: InstId,
    },
    CapabilityMissing {
        location: VerifyLocation,
        capability: JirCapability,
    },
    StageMismatch {
        caller: SignatureId,
        callee: SignatureId,
    },
    CallGraphKeyMismatch {
        key: SignatureId,
        function: SignatureId,
    },
    ExecutableGraph {
        message: String,
    },
    UnresolvedType {
        location: VerifyLocation,
        type_id: TypeId,
    },
    UninitializedPlace {
        instruction: InstId,
        place: PlaceId,
    },
    MissingValue {
        value: ValueId,
        context: &'static str,
    },
    NonRuntimeValue {
        value: ValueId,
        context: &'static str,
    },
    MissingPlace {
        place: PlaceId,
        context: &'static str,
    },
    CountMismatch {
        location: VerifyLocation,
        label: &'static str,
        expected: usize,
        actual: usize,
    },
    TypeMismatch {
        location: VerifyLocation,
        label: &'static str,
        expected: Option<TypeId>,
        actual: Option<TypeId>,
    },
    Descriptor {
        instruction: InstId,
        operation: VerifyDescriptorOperation,
        expected: Option<TypeId>,
        actual: Option<TypeId>,
    },
    Constant {
        constant: ConstId,
        expected: Option<TypeId>,
        actual: Option<TypeId>,
        label: VerifyConstantLabel,
        reason: VerifyConstantReason,
    },
    Context {
        label: String,
        source: Box<VerifyError>,
    },
    Projection {
        place: PlaceId,
        kind: VerifyProjectionKind,
        field: Option<String>,
        reason: VerifyProjectionReason,
        expected_offset: Option<u64>,
        expected_size: Option<u64>,
        actual_offset: Option<u64>,
        actual_size: Option<u64>,
        expected_type: Option<TypeId>,
        actual_type: Option<TypeId>,
    },
    TypeShape {
        type_id: TypeId,
        definition: Option<AggregateId>,
        reason: VerifyTypeShapeReason,
    },
    TypeInfo {
        owner: Option<MetadataOwnerId>,
        id: Option<TypeInfoId>,
        reason: VerifyTypeInfoReason,
    },
    Effect {
        block: BlockId,
        reason: VerifyEffectReason,
        expected: Option<usize>,
        actual: Option<usize>,
        value: Option<ValueId>,
    },
    UnknownSignature {
        location: VerifyLocation,
        signature: SignatureId,
    },
    UnregisteredConstant {
        instruction: InstId,
        constant: ConstId,
    },
    CallContextPresence {
        instruction: InstId,
    },
    EmptyRawBytes {
        instruction: InstId,
    },
    UnknownSuccessor {
        from: BlockId,
        to: BlockId,
    },
    RuntimeForbiddenTerminator,
    InlineAsm {
        instruction: InstId,
        name: Option<String>,
        reason: VerifyInlineAsmReason,
    },
    ValueDominance {
        value: ValueId,
        reason: VerifyDominanceReason,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifyError {
    /// The function signature whose JIR was checked. Metadata-only checks use
    /// `None`; malformed function records always carry this identity.
    pub function: Option<SignatureId>,
    /// Exact executable body identity when the error came through graph
    /// admission. `function` remains the shape/diagnostic identity.
    pub body: Option<Box<ExecutableBodyKey>>,
    pub kind: VerifyErrorKind,
}

impl VerifyError {
    pub(crate) fn kind(kind: VerifyErrorKind) -> Self {
        Self {
            function: None,
            body: None,
            kind,
        }
    }

    pub(crate) fn at_function(function: SignatureId, kind: VerifyErrorKind) -> Self {
        Self {
            function: Some(function),
            body: None,
            kind,
        }
    }

    pub fn with_function(self, function: SignatureId) -> Self {
        Self {
            function: Some(function),
            body: self.body,
            kind: self.kind,
        }
    }

    pub fn with_body(self, body: ExecutableBodyKey) -> Self {
        Self {
            function: self.function,
            body: Some(Box::new(body)),
            kind: self.kind,
        }
    }

    pub fn with_context(self, label: impl Into<String>) -> Self {
        let label = label.into();
        let function = self.function;
        let body = self.body.clone();
        Self {
            function,
            body,
            kind: VerifyErrorKind::Context {
                label,
                source: Box::new(self),
            },
        }
    }

    pub fn constant(
        function: SignatureId,
        constant: ConstId,
        expected: Option<TypeId>,
        actual: Option<TypeId>,
        reason: VerifyConstantReason,
    ) -> Self {
        Self::constant_with_label(
            function,
            constant,
            expected,
            actual,
            VerifyConstantLabel::Constant,
            reason,
        )
    }

    pub fn constant_with_label(
        function: SignatureId,
        constant: ConstId,
        expected: Option<TypeId>,
        actual: Option<TypeId>,
        label: VerifyConstantLabel,
        reason: VerifyConstantReason,
    ) -> Self {
        Self {
            function: Some(function),
            body: None,
            kind: VerifyErrorKind::Constant {
                constant,
                expected,
                actual,
                label,
                reason,
            },
        }
    }

    pub fn layout_failure(&self) -> Option<&jai_semantic_model::LayoutFailure> {
        match &self.kind {
            VerifyErrorKind::Layout(failure) => Some(failure),
            VerifyErrorKind::Context { source, .. } => source.layout_failure(),
            VerifyErrorKind::TypeInfo {
                reason: VerifyTypeInfoReason::Record(TypeInfoError::Layout(error)),
                ..
            } => error.source_failure(),
            _ => None,
        }
    }

    pub fn identity(&self) -> DiagnosticIdentity {
        if let Some(failure) = self.layout_failure() {
            return failure.cause.identity();
        }
        match &self.kind {
            VerifyErrorKind::Context { source, .. } => source.identity(),
            kind => DiagnosticIdentity::from_kind(verify_identity_kind(kind)),
        }
    }

    pub fn arguments(&self) -> Vec<DiagnosticArgument> {
        if let Some(failure) = self.layout_failure() {
            return failure.cause.arguments();
        }
        let mut arguments = self
            .function
            .into_iter()
            .map(|function| DiagnosticArgument::count(u64::from(function.0)))
            .collect::<Vec<_>>();
        let kind = match &self.kind {
            VerifyErrorKind::Context { label, source } => {
                arguments.push(DiagnosticArgument::operation(label.clone()));
                let source_arguments = source.arguments();
                let inherited_function =
                    self.function.is_some() && source.function == self.function;
                arguments.extend(
                    source_arguments
                        .into_iter()
                        .skip(usize::from(inherited_function)),
                );
                return arguments;
            },
            kind => kind,
        };
        match kind {
            VerifyErrorKind::Layout(failure) => arguments.extend(failure.cause.arguments()),
            VerifyErrorKind::FunctionMissingSignature
            | VerifyErrorKind::FunctionMissingEntryBlock
            | VerifyErrorKind::RuntimeForbiddenTerminator => {},
            VerifyErrorKind::BlockUnstableId {
                block,
                expected,
                actual,
            } => {
                arguments.extend([
                    DiagnosticArgument::count(u64::from(block.0)),
                    DiagnosticArgument::count(u64::from(*expected)),
                    DiagnosticArgument::count(u64::from(*actual)),
                ]);
            },
            VerifyErrorKind::BlockMissingTerminator { block } => {
                arguments.push(DiagnosticArgument::count(u64::from(block.0)))
            },
            VerifyErrorKind::BlockParameterDefinitionMismatch { block, value }
            | VerifyErrorKind::BlockMissingParameter { block, value } => arguments.extend([
                DiagnosticArgument::count(u64::from(block.0)),
                DiagnosticArgument::count(u64::from(value.0)),
            ]),
            VerifyErrorKind::ValueUnstableId {
                value,
                expected,
                actual,
            } => arguments.extend([
                DiagnosticArgument::count(u64::from(value.0)),
                DiagnosticArgument::count(u64::from(*expected)),
                DiagnosticArgument::count(u64::from(*actual)),
            ]),
            VerifyErrorKind::ValueUnknownParameterBlock { value, block } => arguments.extend([
                DiagnosticArgument::count(u64::from(value.0)),
                DiagnosticArgument::count(u64::from(block.0)),
            ]),
            VerifyErrorKind::ValueUnknownDefiningInstruction { value, instruction } => arguments
                .extend([
                    DiagnosticArgument::count(u64::from(value.0)),
                    DiagnosticArgument::count(u64::from(instruction.0)),
                ]),
            VerifyErrorKind::PlaceInvalidId { place } => {
                arguments.push(DiagnosticArgument::count(u64::from(place.0)))
            },
            VerifyErrorKind::OriginalValueNotByValue { place, instruction }
            | VerifyErrorKind::BinderObservationNonInput { place, instruction } => arguments
                .extend([
                    DiagnosticArgument::count(u64::from(place.0)),
                    DiagnosticArgument::count(u64::from(instruction.0)),
                ]),
            VerifyErrorKind::PlaceInvalidStorageRoot { place, root } => arguments.extend([
                DiagnosticArgument::count(u64::from(place.0)),
                DiagnosticArgument::count(u64::from(root.0)),
            ]),
            VerifyErrorKind::PlaceInvalidAlignment { place, alignment } => arguments.extend([
                DiagnosticArgument::count(u64::from(place.0)),
                DiagnosticArgument::count(u64::from(*alignment)),
            ]),
            VerifyErrorKind::PlaceAlignmentMismatch {
                place,
                expected,
                actual,
            } => arguments.extend([
                DiagnosticArgument::count(u64::from(place.0)),
                DiagnosticArgument::count(*expected),
                DiagnosticArgument::count(u64::from(*actual)),
            ]),
            VerifyErrorKind::PlaceAddressSpaceMismatch {
                place,
                expected,
                actual,
            } => arguments.extend([
                DiagnosticArgument::count(u64::from(place.0)),
                DiagnosticArgument::operation(address_space_name(*expected)),
                DiagnosticArgument::operation(address_space_name(*actual)),
            ]),
            VerifyErrorKind::InstructionMissingFromBlock { block, instruction } => arguments
                .extend([
                    DiagnosticArgument::count(u64::from(block.0)),
                    DiagnosticArgument::count(u64::from(instruction.0)),
                ]),
            VerifyErrorKind::InstructionDuplicateBlock { instruction }
            | VerifyErrorKind::InstructionUnstableId { instruction, .. }
            | VerifyErrorKind::InstructionUnowned { instruction }
            | VerifyErrorKind::DispatchNonDirect { instruction }
            | VerifyErrorKind::DispatchMissingInstruction { instruction }
            | VerifyErrorKind::CallOriginNonCall { instruction }
            | VerifyErrorKind::CallOriginMissingInstruction { instruction } => {
                arguments.push(DiagnosticArgument::count(u64::from(instruction.0)))
            },
            VerifyErrorKind::InstructionResultDefinitionMismatch {
                instruction,
                result,
            } => arguments.extend([
                DiagnosticArgument::count(u64::from(instruction.0)),
                DiagnosticArgument::count(u64::from(result.0)),
            ]),
            VerifyErrorKind::RuntimeCompileTimeOperation => {},
            VerifyErrorKind::CompileTimeValueEscape { value } => {
                arguments.push(DiagnosticArgument::count(u64::from(value.0)))
            },
            VerifyErrorKind::TrapMissingSource { block } => {
                arguments.push(DiagnosticArgument::count(u64::from(block.0)))
            },
            VerifyErrorKind::DebugParameterIncomingValueNotEntryParameter { value } => {
                arguments.push(DiagnosticArgument::count(u64::from(value.0)))
            },
            VerifyErrorKind::DebugBreakMissingSource { instruction } => {
                arguments.push(DiagnosticArgument::count(u64::from(instruction.0)))
            },
            VerifyErrorKind::DebugScopeUnstableId {
                scope,
                expected,
                actual,
            } => arguments.extend([
                DiagnosticArgument::count(u64::from(scope.0)),
                DiagnosticArgument::count(u64::from(*expected)),
                DiagnosticArgument::count(u64::from(*actual)),
            ]),
            VerifyErrorKind::DebugScopeDuplicateId { scope } => {
                arguments.push(DiagnosticArgument::count(u64::from(scope.0)))
            },
            VerifyErrorKind::DebugScopeMissingReference {
                source,
                edge,
                target,
                location,
            }
            | VerifyErrorKind::DebugScopeOwnerWrongKind {
                source,
                edge,
                target,
                location,
            } => {
                arguments.push(DiagnosticArgument::operation(edge.label()));
                if let Some(source) = source {
                    arguments.push(DiagnosticArgument::count(u64::from(source.0)));
                }
                arguments.push(DiagnosticArgument::count(u64::from(target.0)));
                arguments.extend(location_arguments(*location));
            },
            VerifyErrorKind::DebugScopeCycle {
                scope,
                edge,
                location,
            } => {
                arguments.extend([
                    DiagnosticArgument::operation(edge.label()),
                    DiagnosticArgument::count(u64::from(scope.0)),
                ]);
                arguments.extend(location_arguments(*location));
            },
            VerifyErrorKind::DebugSourceMapMissingInstruction { instruction } => {
                arguments.push(DiagnosticArgument::count(u64::from(instruction.0)))
            },
            VerifyErrorKind::CapabilityMissing {
                location,
                capability,
            } => {
                arguments.push(DiagnosticArgument::operation(capability.name()));
                arguments.extend(location_arguments(*location));
            },
            VerifyErrorKind::StageMismatch { caller, callee } => arguments.extend([
                DiagnosticArgument::count(u64::from(caller.0)),
                DiagnosticArgument::count(u64::from(callee.0)),
            ]),
            VerifyErrorKind::CallGraphKeyMismatch { key, function } => arguments.extend([
                DiagnosticArgument::count(u64::from(key.0)),
                DiagnosticArgument::count(u64::from(function.0)),
            ]),
            VerifyErrorKind::ExecutableGraph { .. } => {},
            VerifyErrorKind::UnresolvedType { location, type_id } => {
                arguments.extend(location_arguments(*location));
                arguments.push(DiagnosticArgument::count(u64::from(type_id.0)));
            },
            VerifyErrorKind::UninitializedPlace { instruction, place } => arguments.extend([
                DiagnosticArgument::count(u64::from(instruction.0)),
                DiagnosticArgument::count(u64::from(place.0)),
            ]),
            VerifyErrorKind::MissingValue { value, context }
            | VerifyErrorKind::NonRuntimeValue { value, context } => {
                arguments.extend([
                    DiagnosticArgument::operation(*context),
                    DiagnosticArgument::count(u64::from(value.0)),
                ]);
            },
            VerifyErrorKind::MissingPlace { place, context } => arguments.extend([
                DiagnosticArgument::operation(*context),
                DiagnosticArgument::count(u64::from(place.0)),
            ]),
            VerifyErrorKind::CountMismatch {
                location,
                label,
                expected,
                actual,
            } => {
                arguments.push(DiagnosticArgument::operation(*label));
                arguments.extend(location_arguments(*location));
                arguments.extend([
                    DiagnosticArgument::count(*expected as u64),
                    DiagnosticArgument::count(*actual as u64),
                ]);
            },
            VerifyErrorKind::TypeMismatch {
                location,
                label,
                expected,
                actual,
            } => {
                arguments.push(DiagnosticArgument::operation(*label));
                arguments.extend(location_arguments(*location));
                if let Some(expected) = expected {
                    arguments.push(DiagnosticArgument::count(u64::from(expected.0)));
                }
                if let Some(actual) = actual {
                    arguments.push(DiagnosticArgument::count(u64::from(actual.0)));
                }
            },
            VerifyErrorKind::Descriptor {
                instruction,
                operation,
                expected,
                actual,
            } => {
                arguments.extend([
                    DiagnosticArgument::operation(descriptor_operation_name(*operation)),
                    DiagnosticArgument::count(u64::from(instruction.0)),
                ]);
                if let Some(expected) = expected {
                    arguments.push(DiagnosticArgument::count(u64::from(expected.0)));
                }
                if let Some(actual) = actual {
                    arguments.push(DiagnosticArgument::count(u64::from(actual.0)));
                }
            },
            VerifyErrorKind::Constant {
                constant,
                expected,
                actual,
                label,
                reason,
            } => {
                arguments.push(DiagnosticArgument::operation(constant_label_name(*label)));
                arguments.push(DiagnosticArgument::count(u64::from(constant.payload())));
                if let Some(expected) = expected {
                    arguments.push(DiagnosticArgument::count(u64::from(expected.0)));
                }
                if let Some(actual) = actual {
                    arguments.push(DiagnosticArgument::count(u64::from(actual.0)));
                }
                arguments.extend(constant_reason_arguments(reason));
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
            } => {
                arguments.extend([
                    DiagnosticArgument::operation(projection_kind_name(*kind)),
                    DiagnosticArgument::operation(projection_reason_name(*reason)),
                    DiagnosticArgument::count(u64::from(place.0)),
                ]);
                if let Some(field) = field {
                    arguments.push(DiagnosticArgument::name(field.clone()));
                }
                push_optional_count(&mut arguments, "expected offset", *expected_offset);
                push_optional_count(&mut arguments, "expected size", *expected_size);
                push_optional_count(&mut arguments, "actual offset", *actual_offset);
                push_optional_count(&mut arguments, "actual size", *actual_size);
                if let Some(expected) = expected_type {
                    arguments.push(DiagnosticArgument::operation("expected type"));
                    arguments.push(DiagnosticArgument::count(u64::from(expected.0)));
                }
                if let Some(actual) = actual_type {
                    arguments.push(DiagnosticArgument::operation("actual type"));
                    arguments.push(DiagnosticArgument::count(u64::from(actual.0)));
                }
            },
            VerifyErrorKind::TypeShape {
                type_id,
                definition,
                reason,
            } => {
                arguments.extend([
                    DiagnosticArgument::operation(type_shape_reason_name(*reason)),
                    DiagnosticArgument::count(u64::from(type_id.0)),
                ]);
                if let Some(definition) = definition {
                    arguments.push(DiagnosticArgument::count(u64::from(definition.0)));
                }
            },
            VerifyErrorKind::TypeInfo { owner, id, reason } => {
                arguments.push(DiagnosticArgument::operation(type_info_reason_name(reason)));
                if let Some(owner) = owner {
                    arguments.push(DiagnosticArgument::operation("owner"));
                    arguments.push(DiagnosticArgument::text(format!("{owner:?}")));
                }
                if let Some(id) = id {
                    arguments.push(DiagnosticArgument::operation("type info"));
                    arguments.push(DiagnosticArgument::count(u64::from(id.payload())));
                }
                arguments.extend(type_info_reason_arguments(reason));
            },
            VerifyErrorKind::Effect {
                block,
                reason,
                expected,
                actual,
                value,
            } => {
                arguments.extend([
                    DiagnosticArgument::operation(effect_reason_name(*reason)),
                    DiagnosticArgument::count(u64::from(block.0)),
                ]);
                if let Some(expected) = expected {
                    arguments.push(DiagnosticArgument::count(*expected as u64));
                }
                if let Some(actual) = actual {
                    arguments.push(DiagnosticArgument::count(*actual as u64));
                }
                if let Some(value) = value {
                    arguments.push(DiagnosticArgument::count(u64::from(value.0)));
                }
            },
            VerifyErrorKind::UnknownSignature {
                location,
                signature,
            } => {
                arguments.extend(location_arguments(*location));
                arguments.push(DiagnosticArgument::count(u64::from(signature.0)));
            },
            VerifyErrorKind::UnregisteredConstant {
                instruction,
                constant,
            } => arguments.extend([
                DiagnosticArgument::count(u64::from(instruction.0)),
                DiagnosticArgument::count(u64::from(constant.payload())),
            ]),
            VerifyErrorKind::CallContextPresence { instruction }
            | VerifyErrorKind::EmptyRawBytes { instruction } => {
                arguments.push(DiagnosticArgument::count(u64::from(instruction.0)))
            },
            VerifyErrorKind::UnknownSuccessor { from, to } => arguments.extend([
                DiagnosticArgument::count(u64::from(from.0)),
                DiagnosticArgument::count(u64::from(to.0)),
            ]),
            VerifyErrorKind::InlineAsm {
                instruction,
                name,
                reason,
            } => {
                arguments.extend([
                    DiagnosticArgument::operation(inline_asm_reason_name(reason)),
                    DiagnosticArgument::count(u64::from(instruction.0)),
                ]);
                if let Some(name) = name {
                    arguments.push(DiagnosticArgument::name(name.clone()));
                }
            },
            VerifyErrorKind::ValueDominance { value, reason } => arguments.extend([
                DiagnosticArgument::operation(dominance_reason_name(*reason)),
                DiagnosticArgument::count(u64::from(value.0)),
            ]),
            VerifyErrorKind::Context { .. } => unreachable!("context was handled above"),
        }
        arguments
    }
}

pub(crate) fn constant_err(
    constant: ConstId,
    expected: Option<TypeId>,
    actual: Option<TypeId>,
    reason: VerifyConstantReason,
) -> VerifyError {
    VerifyError::kind(VerifyErrorKind::Constant {
        constant,
        expected,
        actual,
        label: VerifyConstantLabel::Constant,
        reason,
    })
}

pub(crate) fn type_shape(
    type_id: TypeId,
    definition: Option<AggregateId>,
    reason: VerifyTypeShapeReason,
) -> VerifyError {
    VerifyError::kind(VerifyErrorKind::TypeShape {
        type_id,
        definition,
        reason,
    })
}

pub(crate) fn type_info_err(
    owner: Option<MetadataOwnerId>,
    id: Option<TypeInfoId>,
    reason: VerifyTypeInfoReason,
) -> VerifyError {
    VerifyError::kind(VerifyErrorKind::TypeInfo { owner, id, reason })
}

#[cfg(test)]
mod debug_edge_tests {
    use super::*;

    #[test]
    fn debug_edge_labels_preserve_argument_and_display_spellings() {
        let edges = [
            (VerifyDebugEdge::LexicalParent, "lexical parent"),
            (VerifyDebugEdge::ScopeOwner, "scope owner"),
            (VerifyDebugEdge::InlineOriginScope, "inline origin scope"),
            (VerifyDebugEdge::InlineOriginOwner, "inline origin owner"),
            (VerifyDebugEdge::SourceMapScope, "source map scope"),
            (VerifyDebugEdge::SourceMapOwner, "source map owner"),
            (VerifyDebugEdge::TerminatorScope, "terminator scope"),
            (VerifyDebugEdge::TerminatorOwner, "terminator owner"),
            (VerifyDebugEdge::VariableScope, "variable scope"),
            (VerifyDebugEdge::VariableOwner, "variable owner"),
        ];

        for (edge, label) in edges {
            let error = VerifyError::kind(VerifyErrorKind::DebugScopeMissingReference {
                source: Some(DebugScopeId(4)),
                edge,
                target: DebugScopeId(7),
                location: VerifyLocation::Instruction(InstId(2)),
            });
            assert_eq!(
                error.arguments(),
                vec![
                    DiagnosticArgument::operation(label),
                    DiagnosticArgument::count(4),
                    DiagnosticArgument::count(7),
                    DiagnosticArgument::count(2),
                ],
                "structured arguments for {edge:?}"
            );
            assert_eq!(
                error.to_string(),
                format!(
                    "debug scope 4 {} references missing scope 7 at instruction 2",
                    label.replace(' ', "-")
                ),
                "display spelling for {edge:?}"
            );
        }
    }
}
