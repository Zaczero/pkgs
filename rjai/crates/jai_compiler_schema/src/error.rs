use std::fmt;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ValidationError {
    AbiVersion(u32),
    DuplicateName {
        scope: String,
        name: String,
    },
    DuplicateEnumValue {
        enum_name: String,
        name: String,
    },
    UnknownBackingType {
        enum_name: String,
        ty: String,
    },
    DiscriminantCollision {
        enum_name: String,
        discriminant: i64,
    },
    InvalidEnumDiscriminant {
        enum_name: String,
        name: String,
        discriminant: i64,
        backing: String,
    },
    InvalidFlagDiscriminant {
        enum_name: String,
        name: String,
        discriminant: Option<i64>,
    },
    UnresolvedType {
        record: String,
        field: String,
        ty: String,
    },
    InvalidMemberType {
        record: String,
        field: String,
        referenced: String,
    },
    UnsupportedFixedArrayElement {
        record: String,
        field: String,
        ty: String,
    },
    InvalidDefault {
        record: String,
        field: String,
        expected: String,
    },
    UnknownEnumDefault {
        record: String,
        field: String,
        value: String,
    },
    EnumDefaultForNonEnum {
        record: String,
        field: String,
        ty: String,
    },
    UnownedField {
        record: String,
        field: String,
    },
    MissingOperationTarget {
        operation: String,
    },
    CodeNodeMissingDeclaration {
        name: String,
    },
    CodeNodeNotCatalogued {
        name: String,
    },
    CodeNodeUnknownKind {
        name: String,
        kind: String,
    },
    CodeFieldUnknownKind {
        field: String,
        kind: String,
    },
    CodeFieldChildRoleMismatch {
        field: String,
        operation: String,
    },
    CodeFieldShapeMismatch {
        record: String,
        field: String,
        expected: String,
        actual: Option<String>,
    },
    CodeFieldMissingDeclaration {
        field: String,
        kind: Option<String>,
    },
    CodeFieldInvalidChildType {
        field: String,
        ty: String,
    },
    CodeFieldConsumerMismatch {
        field: String,
        consumer: String,
        expected: String,
        actual: String,
    },
    DispatchAbiVersion(u32),
    DuplicateDispatchId(u16),
    DuplicateDispatchName(String),
    EmptyDispatchSignature {
        name: String,
    },
    EmptyDispatchRoles {
        name: String,
    },
    InvalidDispatchComputedResult {
        name: String,
    },
}

impl fmt::Display for ValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AbiVersion(version) => write!(f, "unsupported schema ABI version {version}"),
            Self::DuplicateName { scope, name } => write!(f, "duplicate name {name:?} in {scope}"),
            Self::DuplicateEnumValue { enum_name, name } => {
                write!(f, "duplicate enum value {name:?} in {enum_name}")
            },
            Self::UnknownBackingType { enum_name, ty } => {
                write!(f, "enum {enum_name} has unknown backing type {ty}")
            },
            Self::DiscriminantCollision {
                enum_name,
                discriminant,
            } => write!(f, "enum {enum_name} repeats discriminant {discriminant}"),
            Self::InvalidEnumDiscriminant {
                enum_name,
                name,
                discriminant,
                backing,
            } => write!(
                f,
                "enum {enum_name}.{name} discriminant {discriminant} does not fit {backing}"
            ),
            Self::InvalidFlagDiscriminant {
                enum_name,
                name,
                discriminant,
            } => write!(
                f,
                "flag enum {enum_name}.{name} must have a zero or single-bit discriminant, got {discriminant:?}"
            ),
            Self::UnresolvedType { record, field, ty } => {
                write!(f, "{record}.{field} references unresolved type {ty}")
            },
            Self::InvalidMemberType {
                record,
                field,
                referenced,
            } => write!(
                f,
                "{record}.{field} must reference an earlier typed member, got {referenced}"
            ),
            Self::UnsupportedFixedArrayElement { record, field, ty } => write!(
                f,
                "{record}.{field} has unsupported fixed-array element type {ty}"
            ),
            Self::InvalidDefault {
                record,
                field,
                expected,
            } => write!(
                f,
                "invalid default for {record}.{field}; expected {expected}"
            ),
            Self::UnknownEnumDefault {
                record,
                field,
                value,
            } => write!(f, "{record}.{field} names unknown enum value {value}"),
            Self::EnumDefaultForNonEnum { record, field, ty } => write!(
                f,
                "{record}.{field} uses an enum default for non-enum type {ty}"
            ),
            Self::UnownedField { record, field } => {
                write!(f, "{record}.{field} has no owning crate")
            },
            Self::MissingOperationTarget { operation } => {
                write!(f, "operation {operation} has no emitted target")
            },
            Self::CodeNodeMissingDeclaration { name } => {
                write!(f, "Code node {name} has no generated module declaration")
            },
            Self::CodeNodeNotCatalogued { name } => {
                write!(
                    f,
                    "generated Code declaration {name} is absent from the node catalog"
                )
            },
            Self::CodeNodeUnknownKind { name, kind } => {
                write!(f, "Code node {name} has unknown node kind {kind}")
            },
            Self::CodeFieldUnknownKind { field, kind } => {
                write!(f, "Code field {field} names unknown node kind {kind}")
            },
            Self::CodeFieldChildRoleMismatch { field, operation } => write!(
                f,
                "Code field {field} must provide a child role exactly when its operation is `child`, got `{operation}`"
            ),
            Self::CodeFieldShapeMismatch {
                record,
                field,
                expected,
                actual,
            } => write!(
                f,
                "Code field {record}.{field} must declare {expected}, got {actual:?}"
            ),
            Self::CodeFieldMissingDeclaration { field, kind } => write!(
                f,
                "Code field {field} for {kind:?} has no matching storage declaration"
            ),
            Self::CodeFieldInvalidChildType { field, ty } => write!(
                f,
                "Code child field {field} must be a pointer to a Code node, got {ty}"
            ),
            Self::CodeFieldConsumerMismatch {
                field,
                consumer,
                expected,
                actual,
            } => write!(
                f,
                "Code field {field} disagrees with {consumer}: expected {expected}, got {actual}"
            ),
            Self::DispatchAbiVersion(version) => {
                write!(f, "unsupported dispatch schema ABI version {version}")
            },
            Self::DuplicateDispatchId(id) => write!(f, "dispatch catalog repeats id {id}"),
            Self::DuplicateDispatchName(name) => {
                write!(f, "dispatch catalog repeats name {name:?}")
            },
            Self::EmptyDispatchSignature { name } => write!(f, "dispatch {name} has no signature"),
            Self::EmptyDispatchRoles { name } => write!(f, "dispatch {name} has no roles"),
            Self::InvalidDispatchComputedResult { name } => {
                write!(f, "dispatch {name} has an unsupported computed result")
            },
        }
    }
}
impl std::error::Error for ValidationError {}

#[derive(Debug)]
pub enum LoadError {
    Io(std::io::Error),
    Ron(ron::error::SpannedError),
    Invalid(ValidationError),
}
impl fmt::Display for LoadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => error.fmt(f),
            Self::Ron(error) => error.fmt(f),
            Self::Invalid(error) => error.fmt(f),
        }
    }
}
impl std::error::Error for LoadError {}
impl From<std::io::Error> for LoadError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}
impl From<ron::error::SpannedError> for LoadError {
    fn from(error: ron::error::SpannedError) -> Self {
        Self::Ron(error)
    }
}
