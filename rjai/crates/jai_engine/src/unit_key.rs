//! Analysis-unit identity: the typed id newtypes and the `UnitKey` that names each unit.

use std::num::NonZeroU64;

use jai_base::UnitId;

macro_rules! id_type {
    ($name:ident) => {
        #[derive(
            Clone,
            Copy,
            Debug,
            PartialEq,
            Eq,
            PartialOrd,
            Ord,
            Hash,
            serde::Serialize,
            serde::Deserialize,
        )]
        pub struct $name(pub u64);
    };
}

id_type!(Revision);
id_type!(ContinuationId);
id_type!(ModuleInstanceId);
id_type!(DeclId);
id_type!(ProcInstanceId);
id_type!(ConstEvalId);
id_type!(ComptimeTaskId);
id_type!(CodeTreeProjectionId);
id_type!(CodegenFunctionId);
id_type!(CodegenUnitId);

/// Process-unique identity of a source-value producer. Copying an ID refers to
/// the same producer; a new activation must obtain a fresh ID.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SemanticWorkId(NonZeroU64);

impl SemanticWorkId {
    pub fn fresh() -> Self {
        static PRODUCERS: jai_base::TicketSource = jai_base::TicketSource::new();
        Self(
            PRODUCERS
                .try_issue()
                .expect("semantic work id space exhausted"),
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UnitComptimeTaskKey {
    pub unit: UnitId,
    pub task: ComptimeTaskId,
}

/// An execution task's actual owning domain, independent of a driver's local slot.
///
/// Source values retain their original semantic activation, including template
/// ownership before a module instance exists. Neither form grants execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ComptimeTaskKey {
    /// A queued task issued by a concrete unit.
    Unit(UnitComptimeTaskKey),
    /// Execution of one exclusively elected source-value producer.
    SourceValue(SemanticWorkId),
}

impl From<UnitComptimeTaskKey> for ComptimeTaskKey {
    fn from(key: UnitComptimeTaskKey) -> Self {
        Self::Unit(key)
    }
}

impl From<ComptimeTaskKey> for UnitKey {
    fn from(key: ComptimeTaskKey) -> Self {
        match key {
            ComptimeTaskKey::Unit(key) => Self::ComptimeTask(key),
            ComptimeTaskKey::SourceValue(work) => Self::SourceValue(work),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UnitRevisionKey {
    pub unit: UnitId,
    pub revision: Revision,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkspaceRevisionKey(pub Revision);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TypeLayoutKey {
    pub unit: UnitId,
    pub type_id: u64,
    pub target_id: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NameUseKey(pub u64);

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum UnitKey {
    Lex(UnitRevisionKey),
    Parse(UnitRevisionKey),
    LowerHir(UnitRevisionKey),
    ModuleHeader {
        unit: UnitId,
        module: ModuleInstanceId,
    },
    DeclHeader {
        unit: UnitId,
        declaration: DeclId,
    },
    ResolveName {
        unit: UnitId,
        name_use: NameUseKey,
    },
    TypeLayout(TypeLayoutKey),
    ProcSignature {
        unit: UnitId,
        procedure: ProcInstanceId,
    },
    ProcBody {
        unit: UnitId,
        procedure: ProcInstanceId,
    },
    ConstValue {
        unit: UnitId,
        evaluation: ConstEvalId,
    },
    ComptimeTask(UnitComptimeTaskKey),
    /// Native/VM execution belonging to the original source-value activation.
    SourceValue(SemanticWorkId),
    CodeTreeProjection {
        unit: UnitId,
        projection: CodeTreeProjectionId,
    },
    DataImage(WorkspaceRevisionKey),
    CodegenFunction {
        unit: UnitId,
        function: CodegenFunctionId,
    },
    CodegenUnit {
        unit: UnitId,
        codegen_unit: CodegenUnitId,
    },
    LinkPlan(WorkspaceRevisionKey),
}
