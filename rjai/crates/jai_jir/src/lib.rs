#![feature(deref_patterns)]
#![forbid(unsafe_code)]
// Retained semantic and executable graphs exceed the default compiler
// trait-proof depth when checking Send and Sync.
#![recursion_limit = "384"]
#![expect(
    clippy::result_large_err,
    reason = "verification and graph errors carry an ExecutableBodyKey (208 bytes) by value; \
              interning executable body keys is the owning fix"
)]

use std::borrow::Borrow;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::Write;

use jai_base::{DiagnosticArgument, DiagnosticIdentity, DispatchId, FileId, TextRange};
pub use jai_comptime_protocol::HostEffectRequest;
mod identity;
pub use identity::{
    ExecutableBodyIdentity, ExecutableBodyKey, ExecutableBodyOrigin, ExecutableOutputAppend,
    ExecutableSpecialization, ExecutableStage, GraphBodyPurpose, OutputBodySelection,
    OutputBodySelectionError, OutputPreparationError, PreparedExecutableOutput,
    SyntheticExpressionPurpose, SyntheticExpressionSlot,
};
mod code_schema;
mod frozen_image;
pub use frozen_image::{
    FrozenSemanticImage, FrozenSemanticImageError, FrozenSemanticRoots, SemanticDemandManifest,
};
use jai_semantic_model::{
    AggregateId, AggregateKind, AggregateStore, ConstId, ConstantInterner, ConstantValue,
    ExecutableCallingConvention, ExecutableSignature, LayoutError, LayoutFieldRole, LayoutStore,
    MetadataOwnerId, TargetSpec, Type, TypeId, TypeInfoByOwner, TypeInfoData, TypeInfoError,
    TypeInfoId, TypeInterner,
};
#[cfg(test)]
use jai_semantic_model::{ExecutableProviderDeclaration, ExecutableSourceIdentity};
use num_bigint::BigInt;
use num_traits::{One, ToPrimitive, Zero};
mod graph;
pub use graph::{
    CallableBodyIssuer, CallableBodyIssuerId, CertifiedCallableIssuance, CertifiedDataReference,
    CertifiedValueReference, CoordinationRequirement, DirectCallTarget, ExecutableGraph,
    ExecutableGraphBuilder, ExecutableGraphError, ExecutableInstructionSite, ExecutionRequirements,
    ExternalInstruction, ForeignLinkTarget, FunctionRefTarget, NativeServiceRequirement,
    NativeSymbolBinding, symbol_source_name,
};
mod program;
pub use program::{
    CallableValueRoot, CertifiedJirProgram, CtfeDescriptorImage, CtfeGlobalImages, CtfeGlobals,
    DescriptorInitializers, ForeignUseSite, JirCertificationIdentity, JirProgramIncarnation,
    JirRootKind, NativeActivationInput, NativeDataSite, NativeEmissionInputs, NativeForeignAddress,
    NativeFunctionTarget, NativeGlobalExport, NativeImageSymbols, NativeInputError,
    NativeProcedureExport, RunnableJirProgram, SelectedForeignUse, ctfe_global_symbol,
    ctfe_literal_symbol, native_data_relocations, native_symbol,
};

mod builder;
mod debug_projection;
pub use debug_projection::{DebugProjection, PreparedNativeDebug};
mod debug_sources;
pub use builder::{
    BuildError, DebugLocationOverride, FunctionBuilder, MemberProjection, OperationSource,
};
pub use debug_sources::DebugSourceView;
mod capability;
pub use capability::{JirCapability, JirCapabilitySet};
mod certification;
pub use certification::{TypedConstantEnvironment, ValidatedJirFunction};
pub use program::CertifiedJirFunction;
mod demand;
mod dense_ids;
mod dominance;
use demand::demand_type_metadata;
pub use demand::{
    DemandError, EmittedBodyDemand, demanded_initializer_constants, emitted_body_demand,
    function_mentioned_constants, function_mentioned_types, function_mentioned_types_with,
    function_physical_constants, native_callable_constants,
};
pub use dominance::Dominators;
mod effects;
use effects::close_over_calls;
pub use effects::{Effect, EffectSet, EffectSummary};
mod initialization;
use initialization::{InitializationRequirement, verify_initialization_impl};
mod inline_asm;
pub use inline_asm::{
    InlineAsmBinding, InlineAsmBindingBoundary, InlineAsmBindingDestination, InlineAsmOperand,
    InlineAsmOperandKind, InlineAsmPin, InlineAsmRegion, InlineAsmStatement,
    InlineAsmStatementKind,
};
mod ir;
pub use ir::{
    AddressSpace, BinaryOp, BinderInputIdentity, BinderInputKey, Block, BlockId, BlockParam,
    ByteSource, Callee, CastKind, CheckKind, CodeLiteralValuesPlan, CodeMember,
    CodeNodeSourceField, CompareOp, CompileTimeOp, CtfeResultUse, DebugExpansionKind, DebugGlobal,
    DebugInlineLocation, DebugInlineOrigin, DebugLocationState, DebugScope, DebugScopeId,
    DebugScopeKind, DebugSourceCoordinates, DebugSourceLocation, DebugSourceOwner,
    DebugSourcePosition, DebugVariable, DebugVariableBinding, DebugVariableKind,
    ExecutionResourceOp, ExternalDataLibrary, ForeignProcedureLibrary, Function, FunctionFlags,
    GlobalDeclarationId, GlobalKey, HostEffect, InlineKind, InstId, Instruction, InstructionKind,
    InstructionMetadata, NullCheckSite, OperationSite, OriginalValueView, OverflowMode, Place,
    PlaceId, PlaceInitialization, PlaceRoot, ProjectedMemberId, Projection, SignatureId,
    SourceMapEntry, SourceSpan, StorageScopeId, SwitchCase, Terminator, TerminatorMetadata, Value,
    ValueClass, ValueDefinition, ValueId,
};

mod scalar_intrinsic;
pub use scalar_intrinsic::ScalarIntrinsic;

mod operands;
pub use operands::EmissionOrder;
use operands::{
    instruction_operands, terminator_edges, terminator_operands, terminator_successors,
};
mod semantic_types;
pub use semantic_types::{CallableTypes, same_semantic_type};
use semantic_types::{same_type_or_distinct, strip_distinct};
mod type_info_demand;
use type_info_demand::{
    collect_type_info_handles, demand_type_info_from_constant, demand_type_info_record,
};
mod typed_constants;
use typed_constants::{
    VerifyConstantLeafFailure, verify_aggregate_metadata, verify_constant_leaf_value,
    verify_constant_tree, verify_embedded_constant_tree,
};
mod verify;
mod verify_error;
pub use verify_error::{
    VerifyArrayDescriptorReason, VerifyConstantFieldReason, VerifyConstantLabel,
    VerifyConstantReason, VerifyConstantUnionReason, VerifyDebugEdge, VerifyDescriptorOperation,
    VerifyDominanceReason, VerifyEffectReason, VerifyError, VerifyErrorKind, VerifyInlineAsmReason,
    VerifyLocation, VerifyProjectionKind, VerifyProjectionReason, VerifyTypeInfoReason,
    VerifyTypeShapeReason,
};
use verify_error::{constant_err, type_info_err, type_shape};

#[cfg(test)]
mod tests;
