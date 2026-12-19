//! Owner-qualified semantic records and their immutable executable images.

#[cfg(test)]
use std::sync::Arc;

#[cfg(test)]
use jai_base::{
    FileId, LineIndex, SourceDb, SourceFile, SourceKind, SourceOriginSnapshot, SourceRevision,
    UnitFingerprint, UnitInstanceFingerprint,
};

use crate::AggregateKind;
mod descriptors;
mod image;
pub(crate) mod store_owner;
pub use descriptors::{SourceAggregateLayout, SourceDeclarationOwner};
pub fn admitted_nested_aggregate_name(
    parent_qualified: &str,
    field: Option<&str>,
    kind: AggregateKind,
    occurrence: u32,
) -> String {
    if let Some(field) = field.filter(|name| !name.is_empty()) {
        return format!("{parent_qualified}::{field}");
    }
    match kind {
        AggregateKind::Enum => format!("{parent_qualified}::__anonymous_enum_{occurrence}"),
        AggregateKind::EnumFlags => {
            format!("{parent_qualified}::__anonymous_enum_flags_{occurrence}")
        },
        AggregateKind::Struct => format!("{parent_qualified}::__anonymous_struct_{occurrence}"),
        AggregateKind::Union => format!("{parent_qualified}::__anonymous_union_{occurrence}"),
        AggregateKind::Interface => {
            format!("{parent_qualified}::__anonymous_interface_{occurrence}")
        },
    }
}

pub use image::{
    InstalledTypeBinding, SemanticDeclId, SemanticDeclKind, SemanticDeclaration, SemanticSource,
    SemanticSourceImage, SemanticSourceImageError,
};
#[cfg(any(test, feature = "test-fixtures"))]
pub use image::{LiveSemanticSource, SemanticSourceOwnershipError};
pub use store_owner::{
    AdmittedAggregateFinalization, AdmittedSourceMemberPublication, AdmittedSourceMemberRetirement,
    AggregateFinalizeRefusal, AggregateSelectedInputRefusal, AggregateStoreRead,
    AggregateStoreWrite, AggregateWriteBatch, AggregateWriteDraft, AggregateWriteError,
    AggregateWriteRefusal, AppliedAggregateFinalization, AppliedSourceMemberPublication,
    AppliedSourceMemberRetirement, BuilderValueCheckpoint, CanonicalModuleBindings,
    CanonicalTypeInterner, CheckedMemberTypes, ClosedSemanticValues, CompletedMemberComposition,
    ConstantInternerRead, ConstantInternerWrite, ContentFieldProof, ExecutionProjectionError,
    ExecutionRecordKind, ExecutionRepresentationGrant, JoinedEmittedFrameInputs,
    MemberCompositionPublicationError, MemberShapeConstruction, MemberTypeInputs,
    ModuleBindingAdmissionError, ModuleBindingKey, ModuleBindingProjection,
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
    SemanticDataProjection, SemanticImageRecords, SemanticInputError, SemanticInputReceipt,
    SemanticReadObservation, SemanticRecords, SemanticSourceStores, SemanticStoreOwner,
    SemanticStoreOwnerId, SemanticStoreWriteRefusal, SemanticStoresBuilder, SemanticStoresImage,
    SemanticStoresRead, SemanticStoresWrite, SemanticTypeDenotation, SemanticTypeReceipt,
    SemanticTypeReceiptError, SemanticTypeReference, SourceContentRead,
    SourceMemberConstructionRefusal, SourceMemberNamespaceRead, SourceMemberPublication,
    SourceMemberPublicationError, SourceMemberPublicationRefusal, SourceMemberTypeRead,
    SourceNamespaceRead, SourcePublicationRequest, StructuralSourceMembers, TypeInternerRead,
    TypeInternerWrite, validate_nominal_value_records,
};

#[cfg(test)]
pub(crate) fn private_source_origin(
    bytes: Arc<[u8]>,
    file: Option<FileId>,
    owner: UnitFingerprint,
    instance: Option<jai_codetree::CodeSemanticOwner>,
) -> Arc<SourceOriginSnapshot> {
    let mut db = SourceDb::new();
    let path = format!("rjai-memory-source://{owner:?}");
    let source_file = if let Some(file) = file {
        SourceFile {
            id: file,
            path,
            kind: SourceKind::Physical,
            revision: SourceRevision(1),
            lines: LineIndex::new(&bytes),
            source: bytes,
            origin: None,
        }
    } else {
        let file = db.add_file(path, bytes.to_vec());
        db.get(file)
            .expect("private source database admitted the input")
            .clone()
    };
    let instance = instance.map_or_else(
        || {
            jai_base::SourceOwnerIdentity::Instance(UnitInstanceFingerprint::standalone(
                &source_file.path,
                "semantic-model",
                "source",
                "source-input",
            ))
        },
        |owner| owner.source_origin_owner(),
    );
    Arc::new(SourceOriginSnapshot::new(instance, source_file, &[]))
}

#[cfg(any(test, feature = "test-fixtures"))]
pub(crate) use image::empty_source as empty_fixture_source;
