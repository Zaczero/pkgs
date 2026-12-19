//! The dispatch catalog (`schema/dispatch.ron`): its data model, validation and
//! generated projections.

use std::fs;
use std::path::Path;

use serde::Deserialize;

use crate::catalog::{DispatchComputedResult, DispatchImplementation, DispatchRole};
use crate::error::{LoadError, ValidationError};

pub const DISPATCH_SCHEMA_ABI_VERSION: u32 = 1;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct DispatchDefinition {
    pub id: u16,
    pub name: String,
    pub roles: Vec<DispatchRole>,
    pub claims: Vec<DispatchImplementation>,
    #[serde(default)]
    pub caller_source_origin: bool,
    /// Selects the semantic rule that computes a dispatch result type.
    #[serde(default)]
    pub computed_result: Option<DispatchComputedResult>,
    pub signatures: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct DispatchSchema {
    pub abi_version: u32,
    pub entries: Vec<DispatchDefinition>,
}

pub fn parse_dispatch_schema(source: &str) -> Result<DispatchSchema, LoadError> {
    let schema = ron::from_str::<DispatchSchema>(source)?;
    validate_dispatch(&schema).map_err(LoadError::Invalid)?;
    Ok(schema)
}

pub fn load_dispatch_schema(path: impl AsRef<Path>) -> Result<DispatchSchema, LoadError> {
    parse_dispatch_schema(&fs::read_to_string(path)?)
}

pub fn validate_dispatch(schema: &DispatchSchema) -> Result<(), ValidationError> {
    if schema.abi_version != DISPATCH_SCHEMA_ABI_VERSION {
        return Err(ValidationError::DispatchAbiVersion(schema.abi_version));
    }
    let mut ids = std::collections::BTreeSet::new();
    let mut names = std::collections::BTreeSet::new();
    for entry in &schema.entries {
        if !ids.insert(entry.id) {
            return Err(ValidationError::DuplicateDispatchId(entry.id));
        }
        if !names.insert(&entry.name) {
            return Err(ValidationError::DuplicateDispatchName(entry.name.clone()));
        }
        if entry.signatures.is_empty()
            || entry
                .signatures
                .iter()
                .any(|signature| signature.trim().is_empty())
        {
            return Err(ValidationError::EmptyDispatchSignature {
                name: entry.name.clone(),
            });
        }
        if entry.roles.is_empty() {
            return Err(ValidationError::EmptyDispatchRoles {
                name: entry.name.clone(),
            });
        }
        if entry.computed_result.is_some() && entry.name != "initializer_of" {
            return Err(ValidationError::InvalidDispatchComputedResult {
                name: entry.name.clone(),
            });
        }
    }
    Ok(())
}

fn dispatch_implementation_name(implementation: DispatchImplementation) -> &'static str {
    match implementation {
        DispatchImplementation::Synthetic => "DispatchImplementation::Synthetic",
        DispatchImplementation::ForeignNoSymbol => "DispatchImplementation::ForeignNoSymbol",
        DispatchImplementation::Compiler => "DispatchImplementation::Compiler",
        DispatchImplementation::IntrinsicNoSymbol => "DispatchImplementation::IntrinsicNoSymbol",
    }
}

fn dispatch_constant_name(name: &str) -> String {
    let mut result = String::from("DISPATCH_");
    for byte in name.bytes() {
        result.push(if byte.is_ascii_alphanumeric() {
            byte.to_ascii_uppercase() as char
        } else {
            '_'
        });
    }
    result
}

fn dispatch_constant_names(schema: &DispatchSchema) -> Vec<String> {
    let mut names = std::collections::BTreeSet::new();
    schema
        .entries
        .iter()
        .map(|entry| {
            let base = dispatch_constant_name(&entry.name);
            let mut name = base.clone();
            let mut suffix = 2;
            while !names.insert(name.clone()) {
                name = format!("{base}_{suffix}");
                suffix += 1;
            }
            name
        })
        .collect()
}

pub(crate) fn generate_dispatch_ids(schema: &DispatchSchema) -> String {
    let mut output = format!(
        "// Generated from schema/dispatch.ron; ABI version {}.\n\n",
        schema.abi_version
    );
    for (entry, constant) in schema.entries.iter().zip(dispatch_constant_names(schema)) {
        output.push_str(&format!(
            "pub const {constant}: DispatchId = DispatchId({});\n",
            entry.id
        ));
    }
    output
}

pub fn generate_dispatch_catalog(schema: &DispatchSchema) -> String {
    let mut output = format!(
        "// Generated from schema/dispatch.ron; ABI version {}.\n\n",
        schema.abi_version
    );
    let constants = dispatch_constant_names(schema);
    for constant in &constants {
        output.push_str(&format!(
            "pub const {constant}: DispatchId = jai_base::{constant};\n"
        ));
    }
    output.push_str("\npub static DISPATCH_CATALOG: &[DispatchEntry] = &[\n");
    for (entry, constant) in schema.entries.iter().zip(constants) {
        let mut roles = 0;
        for role in &entry.roles {
            roles |= *role as u8;
        }
        output.push_str(&format!("    DispatchEntry {{ id: jai_base::{constant}, name: {:?}, roles: DispatchRoles({}), claims: &[", entry.name, roles));
        for claim in &entry.claims {
            output.push_str(&format!("{}, ", dispatch_implementation_name(*claim)));
        }
        output.push_str("], signatures: &[");
        for signature in &entry.signatures {
            output.push_str(&format!("{:?}, ", signature));
        }
        output.push_str("] },\n");
    }
    output.push_str("];\n");
    output.push_str(
        "\n/// Computed dispatch results; `InitializerOf` derives its Context requirement from the selected type's defaults.\n\
         pub static DISPATCH_COMPUTED_RESULTS: &[(DispatchId, DispatchComputedResult)] = &[\n",
    );
    for (entry, constant) in schema.entries.iter().zip(dispatch_constant_names(schema)) {
        if let Some(computed_result) = entry.computed_result {
            output.push_str(&format!(
                "    (jai_base::{constant}, DispatchComputedResult::{computed_result:?}),\n"
            ));
        }
    }
    output.push_str("];\n");
    output.push_str("\npub static CALLER_SOURCE_ORIGIN_DISPATCHES: &[DispatchId] = &[\n");
    for (entry, constant) in schema.entries.iter().zip(dispatch_constant_names(schema)) {
        if entry.caller_source_origin {
            output.push_str(&format!("    jai_base::{constant},\n"));
        }
    }
    output.push_str("];\n");
    output
}
