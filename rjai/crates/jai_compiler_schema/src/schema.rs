//! The compiler schema (`schema/compiler.ron`): its data model and loading.

use std::fs;
use std::path::Path;

use serde::Deserialize;

use crate::error::LoadError;
use crate::validation::validate;

pub const SCHEMA_ABI_VERSION: u32 = 1;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct Schema {
    pub abi_version: u32,
    pub records: Vec<Record>,
    #[serde(default)]
    pub module_declarations: Vec<String>,
    #[serde(default)]
    pub code_fields: Vec<CodeField>,
    #[serde(default)]
    pub code_node_types: Vec<CodeNodeType>,
    pub enums: Vec<EnumDef>,
    pub operations: Vec<Operation>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct CodeField {
    pub name: String,
    pub node_kind: Option<String>,
    /// Declared storage shape of this projection, checked against every
    /// matching Code-node declaration before generating the member table.
    /// Indexed roles on `child_list` fields name the role family at index zero.
    pub jai: JaiType,
    pub operation: String,
    #[serde(default)]
    pub child_role: Option<jai_codetree::CodeChildRole>,
}

/// The named Code-node records exposed by the generated Compiler module.
///
/// `kind: None` is used for the auxiliary Code records (for example
/// `Code_Argument` and `Code_Literal_Values`) which are part of the public
/// schema but are not themselves CodeTree node kinds.  Keeping those entries
/// in the same catalog makes the generated ABI and sema's node classifier
/// agree without pretending that an auxiliary payload is a node.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct CodeNodeType {
    pub name: String,
    #[serde(default)]
    pub base: bool,
    pub kind: Option<String>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct Record {
    pub name: String,
    pub fields: Vec<Field>,
    #[serde(default)]
    pub rust_name: Option<String>,
    #[serde(default)]
    pub inline: bool,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct EnumDef {
    pub name: String,
    /// Parent Jai aggregate for an associated enum such as
    /// `Code_Node.Kind`. `name` remains the member name in that scope.
    #[serde(default)]
    pub owner: Option<String>,
    pub backing: Option<JaiType>,
    pub values: Vec<EnumValue>,
    #[serde(default)]
    pub flags: bool,
    /// Declared by Preload, where every program sees it (`Operating_System_Tag`
    /// behind `OS`); the Compiler module refers to it instead of redeclaring it.
    #[serde(default)]
    pub preload: bool,
}

impl EnumDef {
    pub fn qualified_name(&self) -> String {
        self.owner.as_ref().map_or_else(
            || self.name.clone(),
            |owner| format!("{owner}.{}", self.name),
        )
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct EnumValue {
    pub name: String,
    pub discriminant: Option<i64>,
}

pub(crate) fn resolved_enum_discriminants(
    values: &[EnumValue],
) -> impl Iterator<Item = (&EnumValue, i64)> {
    let mut next = 0i64;
    values.iter().map(move |value| {
        let discriminant = value.discriminant.unwrap_or(next);
        // A following implicit member after i64::MAX collides with this
        // value; validation rejects it. An explicit member resets the sequence.
        next = discriminant.saturating_add(1);
        (value, discriminant)
    })
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct Field {
    pub name: String,
    pub jai: JaiType,
    pub rust: String,
    pub default: Option<DefaultValue>,
    pub owner: Option<Owner>,
    #[serde(default)]
    pub rust_name: Option<String>,
    #[serde(default)]
    pub using: bool,
    #[serde(default)]
    pub using_as: bool,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub enum JaiType {
    String,
    Bool,
    U8,
    U16,
    S32,
    U32,
    U64,
    S64,
    StringArray,
    FixedArray(Box<JaiType>, usize),
    InlineEnum {
        backing: Box<JaiType>,
        flags: bool,
        values: Vec<EnumValue>,
        #[serde(default)]
        specified: bool,
    },
    MemberType(String),
    Pointer(String),
    DynamicArray(String),
    Slice(String),
    Named(String),
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub enum DefaultValue {
    String(String),
    Bool(bool),
    UInt(u64),
    Strings(Vec<String>),
    Enum(String),
    Flags(Vec<String>),
    ZeroedFixedArray(usize),
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub enum Owner {
    Engine,
    Driver,
    Sema,
    Vm,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct Operation {
    pub name: String,
    pub signature: String,
    #[serde(default)]
    pub overloads: Vec<String>,
    pub owner: Option<Owner>,
    pub emitted_target: Option<String>,
}

pub fn parse_schema(source: &str) -> Result<Schema, LoadError> {
    let schema = ron::from_str::<Schema>(source)?;
    validate(&schema).map_err(LoadError::Invalid)?;
    Ok(schema)
}

pub fn load_schema(path: impl AsRef<Path>) -> Result<Schema, LoadError> {
    parse_schema(&fs::read_to_string(path)?)
}
