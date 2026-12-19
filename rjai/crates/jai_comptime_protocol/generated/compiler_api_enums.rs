// Generated from schema/compiler.ron; ABI version 1.

jai_base::reflected_flags! {
    pub struct CodeLiteralValueFlags: u64 {
        const FLOAT = 1;
        const MINUS_SIGN = 2;
    }
}

jai_base::reflected_flags! {
    pub struct CompilerInterceptFlags: u64 {
        const NONE = 0;
        const SKIP_ALL = 1;
        const SKIP_EXPRESSIONS_WITHOUT_NOTES = 2;
        const SKIP_STRUCTS = 4;
        const SKIP_PROCEDURE_BODIES = 8;
        const SKIP_OTHERS = 16;
        const SKIP_IMPORTS = 32;
        const SKIP_PROCEDURE_HEADERS = 64;
        const BATCH_TYPECHECKED = 128;
        const SPECIALIZED_BODIES = 256;
        const PROCEDURE_SIGNATURES = 512;
    }
}

/// Discriminator for the active Code_Literal payload.
#[repr(i64)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize)]
pub enum LiteralCategory {
    Number = 0,
    String = 1,
    Character = 2,
    Boolean = 3,
    Pointer = 4,
    Struct = 5,
    Other = 6,
    Array = 7,
    Uninitialized = 8,
    TypeInfo = 9,
}

impl LiteralCategory {
    pub const fn abi_value(self) -> i64 {
        match self {
            Self::Number => 0,
            Self::String => 1,
            Self::Character => 2,
            Self::Boolean => 3,
            Self::Pointer => 4,
            Self::Struct => 5,
            Self::Other => 6,
            Self::Array => 7,
            Self::Uninitialized => 8,
            Self::TypeInfo => 9,
        }
    }

    pub const fn from_abi_value(value: i64) -> Option<Self> {
        match value {
            0 => Some(Self::Number),
            1 => Some(Self::String),
            2 => Some(Self::Character),
            3 => Some(Self::Boolean),
            4 => Some(Self::Pointer),
            5 => Some(Self::Struct),
            6 => Some(Self::Other),
            7 => Some(Self::Array),
            8 => Some(Self::Uninitialized),
            9 => Some(Self::TypeInfo),
            _ => None,
        }
    }
}

/// The schema-owned Jai `Report` mode, decoded to a typed value at the VM boundary.
#[repr(i64)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize)]
pub enum CompilerReportMode {
    Error = 0,
    ErrorContinuable = 1,
    Warning = 2,
    Info = 3,
}

impl CompilerReportMode {
    pub const fn abi_value(self) -> i64 {
        match self {
            Self::Error => 0,
            Self::ErrorContinuable => 1,
            Self::Warning => 2,
            Self::Info => 3,
        }
    }

    pub const fn from_abi_value(value: i64) -> Option<Self> {
        match value {
            0 => Some(Self::Error),
            1 => Some(Self::ErrorContinuable),
            2 => Some(Self::Warning),
            3 => Some(Self::Info),
            _ => None,
        }
    }
}

/// The Compiler data segment selected for a global allocation.
#[repr(u16)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize)]
pub enum CompilerDataSegmentIndex {
    Writable = 0,
    WritableNoReset = 1,
    ReadOnly = 2,
    Bss = 3,
    UserSegment = 16,
}

impl CompilerDataSegmentIndex {
    pub const fn abi_value(self) -> i64 {
        match self {
            Self::Writable => 0,
            Self::WritableNoReset => 1,
            Self::ReadOnly => 2,
            Self::Bss => 3,
            Self::UserSegment => 16,
        }
    }

    pub const fn from_abi_value(value: i64) -> Option<Self> {
        match value {
            0 => Some(Self::Writable),
            1 => Some(Self::WritableNoReset),
            2 => Some(Self::ReadOnly),
            3 => Some(Self::Bss),
            16 => Some(Self::UserSegment),
            _ => None,
        }
    }
}

/// Declared characteristics of a Compiler data segment.
#[repr(transparent)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct CompilerDataSegmentCharacteristics(u32);

impl CompilerDataSegmentCharacteristics {
    pub const READ: Self = Self(1);
    pub const WRITE: Self = Self(2);
    pub const EXECUTE: Self = Self(4);
    pub const ZEROED: Self = Self(8);

    pub const fn abi_value(self) -> i64 { self.0 as i64 }
    pub const fn from_abi_value(value: i64) -> Option<Self> {
        if value & !15 == 0 { Some(Self(value as u32)) } else { None }
    }
    pub const fn contains(self, flags: Self) -> bool { self.0 & flags.0 == flags.0 }
}

impl std::ops::BitOr for CompilerDataSegmentCharacteristics {
    type Output = Self;
    fn bitor(self, rhs: Self) -> Self { Self(self.0 | rhs.0) }
}

/// Severity of a named static check in a Compiler workspace.
#[repr(i64)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize)]
pub enum CheckMode {
    Off = 0,
    Warning = 1,
    Error = 2,
}

impl CheckMode {
    pub const fn abi_value(self) -> i64 {
        match self {
            Self::Off => 0,
            Self::Warning => 1,
            Self::Error => 2,
        }
    }

    pub const fn from_abi_value(value: i64) -> Option<Self> {
        match value {
            0 => Some(Self::Off),
            1 => Some(Self::Warning),
            2 => Some(Self::Error),
            _ => None,
        }
    }
}

/// The schema-owned logical compiler status, independent of execution phase.
#[repr(i64)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize)]
pub enum CompilerWorkspaceStatus {
    Ok = 0,
    Failed = 1,
}

impl CompilerWorkspaceStatus {
    pub const fn abi_value(self) -> i64 {
        match self {
            Self::Ok => 0,
            Self::Failed => 1,
        }
    }

    pub const fn from_abi_value(value: i64) -> Option<Self> {
        match value {
            0 => Some(Self::Ok),
            1 => Some(Self::Failed),
            _ => None,
        }
    }
}

/// The canonical field-owned public Jai `Message.kind` tag.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize)]
pub enum CompilerMessageKind {
    Uninitialized = 0,
    File = 1,
    Import = 2,
    FailedImport = 3,
    Phase = 4,
    Typechecked = 5,
    Complete = 6,
    DebugDump = 7,
    Error = 8,
    PerformanceReport = 9,
}

impl CompilerMessageKind {
    pub const ALL: &'static [(Self, &'static str)] = &[
        (Self::Uninitialized, "UNINITIALIZED"),
        (Self::File, "FILE"),
        (Self::Import, "IMPORT"),
        (Self::FailedImport, "FAILED_IMPORT"),
        (Self::Phase, "PHASE"),
        (Self::Typechecked, "TYPECHECKED"),
        (Self::Complete, "COMPLETE"),
        (Self::DebugDump, "DEBUG_DUMP"),
        (Self::Error, "ERROR"),
        (Self::PerformanceReport, "PERFORMANCE_REPORT"),
    ];
}

impl CompilerMessageKind {
    pub const fn abi_value(self) -> i64 {
        match self {
            Self::Uninitialized => 0,
            Self::File => 1,
            Self::Import => 2,
            Self::FailedImport => 3,
            Self::Phase => 4,
            Self::Typechecked => 5,
            Self::Complete => 6,
            Self::DebugDump => 7,
            Self::Error => 8,
            Self::PerformanceReport => 9,
        }
    }

    pub const fn from_abi_value(value: i64) -> Option<Self> {
        match value {
            0 => Some(Self::Uninitialized),
            1 => Some(Self::File),
            2 => Some(Self::Import),
            3 => Some(Self::FailedImport),
            4 => Some(Self::Phase),
            5 => Some(Self::Typechecked),
            6 => Some(Self::Complete),
            7 => Some(Self::DebugDump),
            8 => Some(Self::Error),
            9 => Some(Self::PerformanceReport),
            _ => None,
        }
    }
}

impl CompilerMessageKind {
    pub const fn record_name(self) -> &'static str {
        match self {
            Self::Uninitialized => "Message",
            Self::File => "Message_File",
            Self::Import => "Message_Import",
            Self::FailedImport => "Message_Failed_Import",
            Self::Phase => "Message_Phase",
            Self::Typechecked => "Message_Typechecked",
            Self::Complete => "Message_Complete",
            Self::DebugDump => "Message_Debug_Dump",
            Self::Error => "Message",
            Self::PerformanceReport => "Message",
        }
    }
}

pub const COMPILER_MESSAGE_RECORD_NAMES: &[&str] = &[
    "Message",
    "Message_File",
    "Message_Import",
    "Message_Failed_Import",
    "Message_Phase",
    "Message_Debug_Dump",
    "Message_Complete",
    "Message_Typechecked",
];

/// The canonical field-owned public Jai `Message_Import.module_type` tag.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize)]
pub enum CompilerModuleType {
    Uninitialized = 0,
    Preload = 1,
    RuntimeSupport = 2,
    MainProgram = 3,
    File = 4,
}

impl CompilerModuleType {
    pub const ALL: &'static [(Self, &'static str)] = &[
        (Self::Uninitialized, "UNINITIALIZED"),
        (Self::Preload, "PRELOAD"),
        (Self::RuntimeSupport, "RUNTIME_SUPPORT"),
        (Self::MainProgram, "MAIN_PROGRAM"),
        (Self::File, "FILE"),
    ];
}

impl CompilerModuleType {
    pub const fn abi_value(self) -> i64 {
        match self {
            Self::Uninitialized => 0,
            Self::Preload => 1,
            Self::RuntimeSupport => 2,
            Self::MainProgram => 3,
            Self::File => 4,
        }
    }

    pub const fn from_abi_value(value: i64) -> Option<Self> {
        match value {
            0 => Some(Self::Uninitialized),
            1 => Some(Self::Preload),
            2 => Some(Self::RuntimeSupport),
            3 => Some(Self::MainProgram),
            4 => Some(Self::File),
            _ => None,
        }
    }
}
