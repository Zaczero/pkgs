#![forbid(unsafe_code)]
#![feature(gen_blocks, variant_count)]
// Retained Code/type graphs, including persistent member-facet trees, require
// a deeper auto-trait proof than the default.
#![recursion_limit = "512"]

mod aggregates;
mod check_hook;
mod code_capture;
mod constants;
mod data_image;
mod descriptor_records;
mod diagnostic_messages;
mod executable_signature;
mod fingerprint;
pub(crate) use fingerprint::CountingHasher;
mod identity;
mod interner;
mod interner_index;
mod layout;
mod nominal_identity;
mod presentation;
mod print_format;
mod procedure_compatibility;
mod record_slots;
mod runtime_definition;
mod runtime_service;
mod signatures;
mod source;
mod source_library;
mod substitution;
#[cfg(any(test, feature = "test-fixtures"))]
pub mod test_fixtures;
#[cfg(test)]
mod test_support;
mod type_graph;
pub use type_graph::SourceBodyRecords;
mod type_info;

mod types;
mod value_key;

pub use aggregates::{
    AggregateArgument, AggregateArity, AggregateBodyMemberBuilder, AggregateBodyMemberPublication,
    AggregateBodyMemberRecord, AggregateBodyMembers, AggregateCompositionOccurrence,
    AggregateConstantField, AggregateConstantFieldError, AggregateConstructionContext,
    AggregateDeclaration, AggregateDeclarationType, AggregateDeclarationValue, AggregateDef,
    AggregateEnclosingContext, AggregateEnumMember, AggregateFinalizationInputReason,
    AggregateFinalizationInputRefusal, AggregateFinalizationReceipt, AggregateId,
    AggregateInsertionOrigin, AggregateInstanceBuilder, AggregateInstanceError,
    AggregateInstanceKey, AggregateInstanceReservation, AggregateInstanceState, AggregateKey,
    AggregateMemberAccess, AggregateMemberAccessPolicy, AggregateMemberExposure, AggregateMemberId,
    AggregateMemberInitializerOccurrence, AggregateMemberInitializerSource, AggregateMemberLayout,
    AggregateMemberOrigin, AggregateMemberPath, AggregateMemberPathError, AggregateMemberPlacement,
    AggregateMemberRecord, AggregateMemberSource, AggregateMemberSourceSite,
    AggregateMemberVisibility, AggregateNominalRequest, AggregateProducerIdentity,
    AggregateProducerSelection, AggregateSourceId, AggregateStore, AggregateStoreCounters,
    AssociatedDeclarationKind, AssociatedDeclarationLookupError, AssociatedMemberLookupError,
    AssociatedMembersRef, AssociatedTypeMemberLookup, AssociatedTypeMemberNotTypeCause,
    AssociatedTypeMemberUnresolvedCause, CanonicalAggregateDefaultInputs, CapturedAggregateContext,
    CapturedAggregateOwner, CapturedProcedureIdentity, CompletedEnumMembers, CompletedMembers,
    ContextExtent, EnumMemberBuilder, EnumMemberPublication, EnumValue, EnumValueSequence,
    FieldInitialization, FieldInitializationSpec, FieldMemberIter, FieldMemberRecordError,
    FieldMemberRef, FieldMembersRef, FieldSpec, FieldTypeSpec, GenericBinderIdentities,
    GenericBinderSite, GenericParameter, GenericParameterDefault, GenericParameterId,
    GenericParameterOrigin, GenericPathStep, GenericRestriction,
    ImplicitAggregateParameterOccurrence, InlineAggregateStorage, InlineStoragePath,
    InterfaceMemberPublication, InterfaceRequirement, MemberAccessOrigin, MemberPath,
    MemberPathRecords, MemberPathSearch, MemberProductBuilder, MemberProductError,
    MemberProductPublication, MemberProductUnavailable, MemberSelectionError, MemberStep,
    NominalReceipt, PendingSelectedField, ResolvedField, ResolvedFieldsRef,
    ResolvedGenericRestriction, SourceAggregateMemberPath, SourceInitializationField,
    TemplateFieldsRef, TypeInfoPolicy, TypedConstant, UnionTag, UnionTagMemberBinding,
    UnionTagSpec, aggregate_parameter_identity, aggregate_types_are_same,
    aggregate_types_are_same_with_records, bind_union_tag_member, generic_parameter_identity,
    implicit_aggregate_generic_parameter_identity, union_tag_enum_values_pending,
    union_tag_enum_values_pending_with_records, union_tag_member_value_binding,
    union_tag_member_value_binding_with_records,
};
pub(crate) use aggregates::{AggregateFinalizationCommit, PreparedAggregateDefinition};
pub use check_hook::CheckHook;
pub use code_capture::{CodeCaptureBindings, CodeCaptureIssuer};
pub use constants::{
    ArrayConstantFieldError, ByteAddend, ConstId, ConstantAppend, ConstantAppendTarget,
    ConstantBinaryOperation, ConstantEnvironment, ConstantEvaluationFailure, ConstantExpression,
    ConstantExpressionKind, ConstantFit, ConstantFloatPrecision, ConstantInterner,
    ConstantNumericCastMode, ConstantNumericTarget, ConstantNumericType, ConstantOperand,
    ConstantOrigin, ConstantReference, ConstantStorage, ConstantStorageBuilder,
    ConstantStorageError, ConstantStoragePiece, ConstantUnaryOperation, ConstantValue,
    FloatBitPatternError, FloatBits, FloatEvaluationError, FloatIntegerConversion,
    FloatIntegerConversionError, FloatLiteral, FloatLiteralError, FloatWidth, IeeeBinaryFormat,
    IntegerPointerCast, MetadataOwnerId, NumericConstantCastResult, ProcedureConstantReference,
    ProcedureConstantReferences, UnplacedDiagnostic, absolute_pointer_address_is_canonical,
    aggregate_constant_storage_view, character_literal, constant_fit, constant_fit_for_primitive,
    constant_fit_for_primitive_image, constant_fit_with_records,
    constant_requires_original_storage, constant_scalar_bytes, constant_storage_view,
    fixed_array_constant_to_view, fixed_array_constant_to_view_with_construction,
    fixed_array_to_view_length_if_compatible,
    fixed_array_to_view_length_if_compatible_with_records, float_compare_result,
    float_values_equal, integer_literal_fits, integer_pointer_cast, normalize_aggregate_constant,
    normalize_float_constant, normalize_float_constant_with_records, normalize_integer_to_pointer,
    normalize_integer_to_type, numeric_cast_result, parse_constant, resolve_array_constant_fields,
    single_scalar, target_pointer_bits, truncate_float_to_integer,
};
pub use data_image::{
    CodeOutputContext, CodeOutputContextIdentity, CodeOutputProjectionError, DataImage,
    DataImageAllocation, DataImageAllocationOrigin, DataImageIndex, DataImageRelocation,
    DataImageRelocationTarget, DataImageRoot, ElfSectionPlacement, ExportedAllocationReference,
    NativeCompilerGlobal, NativeDataFlags, NativeDataPlacement, NativeSection,
    NativeSectionEmission, NativeSnapshot, OutputProjectionBuilder, OutputReference,
    PreparedAllocationProjection, RetainedSnapshot, ValueProjectionError,
    elf_section_token_is_literal,
};
pub use descriptor_records::{
    DescriptorFieldIdentity, DescriptorFieldKey, DescriptorRecordError, DescriptorRecordField,
    DescriptorRecordView, any_representation_type, any_representation_type_image,
    any_representation_type_image_records, any_representation_type_records, descriptor_record_view,
    descriptor_record_view_image, descriptor_record_view_records,
    fixed_array_descriptor_member_type,
};
pub use diagnostic_messages::{
    array_extent_not_compile_time_integer_message, compile_time_fault_sentence,
};
pub use executable_signature::{ExecutableCallingConvention, ExecutableSignature};
pub use fingerprint::{
    AggregateArgumentSite, AggregateConstantLeaf, SelectedTypeValue, SemanticFingerprint,
    TypeChildRole, TypeFingerprint, TypeIdentityLeaf, TypeNominalLeaf, TypeOutputProjectionError,
    TypeProjectionStep, TypeValueLeaf, TypeValueSite,
};
pub use identity::{
    DeclarationIdentityError, DeclarationIdentityIssuer, DeclarationProductKey,
    ExecutableBodyBindingsId, ExecutableBodyVersionId, ExecutableCallableIdentity,
    ExecutableCallableOrigin, ExecutableCallableSpecialization, ExecutableProviderDeclaration,
    ExecutableSourceIdentity, FileNamespaceId, GeneratedDeclarationIssuer,
    GeneratedDeclarationOwner, GeneratedGraphOccurrence, GeneratedGraphOccurrenceError,
    GeneratedOutputSlot, GenerationOperationId, GenerationOperationIdentity,
    GenerationOperationOwner, GenericBinderAdoption, GenericBinderInput, GenericBinderOccurrence,
    GenericBinderOwnerKey, GraphOperationOrigin, GraphOperationRole, GraphOperationSelection,
    GraphOperationSource, HygieneSourceImage, InitializerSource, LogicalDeclarationId,
    LogicalDeclarationIdentity, LogicalDeclarationOwner, LogicalScopeId, LogicalScopeIdentity,
    LogicalSourceIdentity, LogicalSyntaxContextId, LookupPosition, ScopeIdentityIssuer,
    SemanticDeclarationIdentity, SemanticUniverseId, SourceOrdinal, SourceOrdinalIssuer, SourceUse,
    SourceUseCursor, SourceUseOrder, SourceUseRelationship, StatementOperationRole,
    SyntaxContextIdentityIssuer, provider_generic_binder_owner_key,
};
pub use interner::{TypeAppend, TypeInterner};
pub use jai_base::MAX_TYPE_NESTING;
pub use jai_runtime_abi::{CONTEXT_ENTRY_WRAPPER_SYMBOL, CompileTimeRuntimeService};
pub use layout::{
    DESCRIPTOR_FIELDS, FieldLayout, FloatFormat, FrozenTarget, Layout, LayoutError, LayoutFailure,
    LayoutFailureCause, LayoutFieldOrigin, LayoutFieldRole, LayoutId, LayoutIdentity,
    LayoutOverlayGroup, LayoutParams, LayoutStore, ObjectFormat, OverlayBacking,
    PhysicalAggregateKind, PlacementExtentError, Target, TargetAbi, TargetCpu, TargetDelivery,
    TargetOs, TargetSpec, Triple, TripleEnv, VmTarget, descriptor_field_offset,
    render_layout_failure,
};
pub use nominal_identity::{
    NominalDefinitionIdentity, PrivateNominalIdentity, SourceNominalIdentity,
    SourceNominalIdentityError, SourceReference,
};
pub use presentation::{
    ProcedurePresentation, ProcedureSourceLocation, presentation_name, procedure_presentation_name,
    type_to_diagnostic_string_with_records, type_to_string, type_to_string_with_image_records,
    type_to_string_with_records,
};
pub use print_format::{format_string_has_slot, print_format_control_score_penalty};
pub use procedure_compatibility::{
    ProcedureSignatureComparison, procedure_signature_compatible,
    procedure_signature_compatible_with_type_substitutions,
};
pub use runtime_definition::{
    RuntimeDefinition, RuntimeDefinitionInputs, RuntimeDefinitionValue, RuntimeStartupIntent,
    runtime_startup_intent,
};
pub use runtime_service::{
    CompilerRuntimeModule, CompilerRuntimeSource, RuntimeServiceBindingError,
    RuntimeServiceValueLayout, RuntimeServiceWitness,
};
pub use signatures::{ProcedureSignature, SignatureId, SignatureStore};
pub use source::{
    AdmittedAggregateFinalization, AdmittedSourceMemberPublication, AdmittedSourceMemberRetirement,
    AggregateFinalizeRefusal, AggregateSelectedInputRefusal, AggregateStoreRead,
    AggregateStoreWrite, AggregateWriteBatch, AggregateWriteDraft, AggregateWriteError,
    AggregateWriteRefusal, AppliedAggregateFinalization, AppliedSourceMemberPublication,
    AppliedSourceMemberRetirement, BuilderValueCheckpoint, CanonicalModuleBindings,
    CanonicalTypeInterner, CheckedMemberTypes, ClosedSemanticValues, CompletedMemberComposition,
    ConstantInternerRead, ConstantInternerWrite, ContentFieldProof, ExecutionProjectionError,
    ExecutionRecordKind, ExecutionRepresentationGrant, InstalledTypeBinding,
    JoinedEmittedFrameInputs, MemberCompositionPublicationError, MemberShapeConstruction,
    MemberTypeInputs, ModuleBindingAdmissionError, ModuleBindingKey, ModuleBindingProjection,
    ModuleBindingProjectionInput, ModuleBindingProjectionNeed, ModuleBindingProjectionRequest,
    PendingSourceContentRead, PendingSourceMemberRead, PendingSourceNamespaceRead,
    PortableModuleBindings, PreparedAggregateFinalization, PreparedAggregatePublication,
    PreparedSemanticInputMerge, PreparedSemanticValueAdmission, PreparedSourceMemberPublication,
    PreparedSourceReadAdmission, ProvisionalSourceContent, PublishedAggregateMembers,
    PublishedSourceMember, PublishedSourceMembers, PublishedSourceNamespace,
    ReflectionExecutionInputs, ResolvedSourceMember, SelectedAggregateConstant,
    SelectedBindingReferenceOrigin, SelectedMemberNamespace, SelectedMemberShape,
    SelectedMemberType, SelectedMembers, SelectedModuleBindingInput, SelectedReferenceRefusal,
    SemanticAggregateReference, SemanticConstruction, SemanticConstructionImage,
    SemanticDataProjection, SemanticDeclId, SemanticDeclKind, SemanticDeclaration,
    SemanticImageRecords, SemanticInputError, SemanticInputReceipt, SemanticReadObservation,
    SemanticRecords, SemanticSource, SemanticSourceImage, SemanticSourceImageError,
    SemanticSourceStores, SemanticStoreOwner, SemanticStoreOwnerId, SemanticStoreWriteRefusal,
    SemanticStoresBuilder, SemanticStoresImage, SemanticStoresRead, SemanticStoresWrite,
    SemanticTypeDenotation, SemanticTypeReceipt, SemanticTypeReceiptError, SemanticTypeReference,
    SourceAggregateLayout, SourceContentRead, SourceDeclarationOwner,
    SourceMemberConstructionRefusal, SourceMemberNamespaceRead, SourceMemberPublication,
    SourceMemberPublicationError, SourceMemberPublicationRefusal, SourceMemberTypeRead,
    SourceNamespaceRead, SourcePublicationRequest, StructuralSourceMembers, TypeInternerRead,
    TypeInternerWrite, admitted_nested_aggregate_name, validate_nominal_value_records,
};
#[cfg(any(test, feature = "test-fixtures"))]
pub use source::{LiveSemanticSource, SemanticSourceOwnershipError};
pub use source_library::{
    ForeignBindingRequest, ForeignCallShape, ForeignUseShape, LibraryKind, LibraryModifier,
    LibraryRequirement, LibrarySpec, LinkerLibraryIdentity, NativeHeaderIssue,
    NativeSelectionCandidate, NativeSelectionError, ResolvedLibraryRequest, SelectedForeignLibrary,
    SelectedForeignProvider,
};
pub use substitution::{
    NormalizedSubstitutionValue, Substitution, SubstitutionEntry, SubstitutionError,
    SubstitutionKey, SubstitutionRepresentation, SubstitutionValue,
};
#[cfg(test)]
pub(crate) use test_support::{
    append_test_field, compiler_owned_field_records, complete_empty_member_products, default_field,
};
pub(crate) use type_graph::TypeGraph;
pub use type_info::{
    MissingTypeInfoAssociatedDeclaration, PublishedTypeInfoGraph, SelectedTypeInfoDeclaration,
    SelectedTypeInfoDeclarationType, TYPE_INFO_FLAG_ENUM_NAMES, TYPE_INFO_RECORD_NAMES,
    TYPE_INFO_STRUCT_MEMBER_RECORD_NAME, TYPE_INFO_TAGGED_UNION_BINDING_RECORD_NAME, TypeInfo,
    TypeInfoApplications, TypeInfoArrayKind, TypeInfoAssociatedDeclarationDemand,
    TypeInfoAssociatedDeclarationKey, TypeInfoAssociatedDeclarationProvider,
    TypeInfoAssociatedDeclarationTypeKey, TypeInfoAssociatedDeclarationValue,
    TypeInfoAssociatedStorageError, TypeInfoByOwner, TypeInfoCellResolver, TypeInfoConstant,
    TypeInfoConstantStorageEntry, TypeInfoConstructorShape, TypeInfoData, TypeInfoError,
    TypeInfoGenerationInputs, TypeInfoGraph, TypeInfoGraphConflict, TypeInfoId, TypeInfoKind,
    TypeInfoMember, TypeInfoOwnerView, TypeInfoProcedureDeclarationAttributes, TypeInfoRead,
    TypeInfoSelectionError, TypeInfoSource, TypeInfoStore, TypeInfoStoreGuard,
    TypeInfoStoreIdentity,
};
pub use types::{
    AggregateKind, BUILTIN_TYPE_NAMES, BuiltinType, CallingConvention, DependentTypeMember,
    DependentTypeMemberBase, IntegerRepresentation, PrimitiveType, ProcedureDefaultSource,
    ProcedureDirectives, ProcedureParameter, ProcedureParameterPolicy, ProcedureSpecialization,
    ProcedureSpecializationSlot, ProcedureSpecializationValue, RecursivePointerAlias,
    RuntimeParameter, Type, TypeId, TypeInternInput, integer_widens,
};
pub use value_key::{
    AllocationIdentity, AllocationIdentityExhausted, AllocationReferenceKey, AllocationReservation,
    ArrayViewOriginKey, CodeReferenceKey, CodeReferenceKind, ForeignProcedureKey,
    NormalizedSpecialization, NormalizedValueKey, OriginalResultIdentity,
    OriginalResultIdentityExhausted, ReferenceValueKey, StorageKeyReference, StorageKeyRun,
    StorageValueKey, StorageValueKeyError, ValueKeyDomain,
};
