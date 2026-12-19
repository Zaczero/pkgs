//! The compiler's declarative public ABI, read from `schema/`.
//!
//! The schema owns names, declared Jai types, field order, defaults, intrinsic
//! signatures and the identity of each public code-tree member. It does not
//! own behavior: intrinsic implementations, machine operations, `Type_Info`
//! construction, layout and link policy stay in Rust at their owners, so the
//! schema never becomes a second compiler written in RON.
//!
//! Normal consumers read only checked-in projections. To regenerate them (or
//! check their freshness with `-- --check`), run `cargo run -p
//! jai_compiler_schema --features schema-gen --bin update-compiler-schema`.
//! No compiler build parses the maintainer's RON inputs.

#![forbid(unsafe_code)]

mod catalog;
pub use catalog::*;

/// The embedded Compiler module, shared by every import without parsing or allocation.
pub const fn compiler_module_source() -> &'static str {
    include_str!("../generated/compiler_module.jai")
}

#[cfg(any(feature = "schema-gen", test))]
mod artifacts;
#[cfg(any(feature = "schema-gen", test))]
mod compiler_module;
#[cfg(any(feature = "schema-gen", test))]
mod dispatch;
#[cfg(any(feature = "schema-gen", test))]
mod error;
#[cfg(any(feature = "schema-gen", test))]
mod field_enums;
#[cfg(any(feature = "schema-gen", test))]
mod record_fields;
#[cfg(any(feature = "schema-gen", test))]
mod rust_projections;
#[cfg(any(feature = "schema-gen", test))]
mod schema;
#[cfg(any(feature = "schema-gen", test))]
mod validation;

pub use jai_codetree::{code_tree_roles, code_tree_schema};
#[cfg(any(feature = "schema-gen", test))]
pub use {
    artifacts::{ARTIFACTS, Artifact, stale_generated_artifacts, write_generated_artifacts},
    compiler_module::{enum_declaration, generate_jai_module},
    dispatch::*,
    error::{LoadError, ValidationError},
    rust_projections::{
        generate_code_node_flags, generate_code_node_kind, generate_code_tree_fields,
        generate_compilation_phase, generate_compiler_api_enums, generate_engine_build_options,
    },
    schema::{
        CodeField, CodeNodeType, DefaultValue, EnumDef, EnumValue, Field, JaiType, Operation,
        Owner, Record, SCHEMA_ABI_VERSION, Schema, load_schema, parse_schema,
    },
    validation::validate,
};

#[cfg(test)]
mod tests;
