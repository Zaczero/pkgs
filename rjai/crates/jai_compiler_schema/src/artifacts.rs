//! The generated artifacts, each paired with its generator, and writing or
//! freshness-checking them.

use std::fs;
use std::path::Path;

use crate::compiler_module::generate_jai_module;
use crate::dispatch::{DispatchSchema, generate_dispatch_catalog, generate_dispatch_ids};
use crate::rust_projections::{
    generate_code_node_data_flags, generate_code_node_flags, generate_code_node_kind,
    generate_code_tree_fields, generate_code_tree_roles, generate_compilation_phase,
    generate_compiler_api_enums, generate_engine_build_options, generate_operator_types,
};
use crate::schema::Schema;

/// One checked projection of the canonical schemas.
pub struct Artifact {
    /// Relative to the workspace root, so one invocation can update each
    /// projection in the crate that consumes it.
    pub path: &'static str,
    generate: fn(&Schema, &DispatchSchema) -> String,
}

impl Artifact {
    pub fn contents(&self, schema: &Schema, dispatch: &DispatchSchema) -> String {
        (self.generate)(schema, dispatch)
    }
}

/// Every artifact the update command owns. Writing, the `--check` gate and
/// the freshness test all iterate this table, and that test also requires it
/// to name every file under a crate's `generated/` directory.
pub const ARTIFACTS: &[Artifact] = &[
    Artifact {
        path: "crates/jai_compiler_schema/generated/compiler_module.jai",
        generate: |schema, _| generate_jai_module(schema),
    },
    Artifact {
        path: "crates/jai_parse/generated/operator_types.rs",
        generate: |schema, _| generate_operator_types(schema),
    },
    Artifact {
        path: "crates/jai_codetree/generated/code_tree_fields.rs",
        generate: |schema, _| generate_code_tree_fields(schema),
    },
    Artifact {
        path: "crates/jai_codetree/generated/code_tree_roles.rs",
        generate: |schema, _| generate_code_tree_roles(schema),
    },
    Artifact {
        path: "crates/jai_engine/generated/build_options.rs",
        generate: |schema, _| generate_engine_build_options(schema),
    },
    Artifact {
        path: "crates/jai_comptime_protocol/generated/compiler_api_enums.rs",
        generate: |schema, _| generate_compiler_api_enums(schema),
    },
    Artifact {
        path: "crates/jai_base/generated/dispatch_ids.rs",
        generate: |_, dispatch| generate_dispatch_ids(dispatch),
    },
    Artifact {
        path: "crates/jai_compiler_schema/generated/dispatch.rs",
        generate: |_, dispatch| generate_dispatch_catalog(dispatch),
    },
    Artifact {
        path: "crates/jai_codetree/generated/code_node_flags.rs",
        generate: |schema, _| generate_code_node_flags(schema),
    },
    Artifact {
        path: "crates/jai_codetree/generated/code_node_data_flags.rs",
        generate: |schema, _| generate_code_node_data_flags(schema),
    },
    Artifact {
        path: "crates/jai_codetree/generated/code_node_kind.rs",
        generate: |schema, _| generate_code_node_kind(schema),
    },
    Artifact {
        path: "crates/jai_engine/generated/compilation_phase.rs",
        generate: |schema, _| generate_compilation_phase(schema),
    },
];

/// Write every artifact below `root`, preserving mtimes when bytes are
/// already current.
pub fn write_generated_artifacts(
    root: impl AsRef<Path>,
    schema: &Schema,
    dispatch: &DispatchSchema,
) -> std::io::Result<()> {
    let root = root.as_ref();
    for artifact in ARTIFACTS {
        let path = root.join(artifact.path);
        let contents = artifact.contents(schema, dispatch);
        let current = match fs::read(&path) {
            Ok(existing) => existing == contents.as_bytes(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
            Err(error) => return Err(error),
        };
        if !current {
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::write(path, contents)?;
        }
    }
    Ok(())
}

/// Return every artifact whose bytes below `root` differ from the canonical
/// output. Missing files are stale; the check never creates or writes anything.
pub fn stale_generated_artifacts(
    root: impl AsRef<Path>,
    schema: &Schema,
    dispatch: &DispatchSchema,
) -> std::io::Result<Vec<&'static str>> {
    let root = root.as_ref();
    let mut stale = Vec::new();
    for artifact in ARTIFACTS {
        match fs::read(root.join(artifact.path)) {
            Ok(existing) if existing == artifact.contents(schema, dispatch).as_bytes() => {},
            Ok(_) => stale.push(artifact.path),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => stale.push(artifact.path),
            Err(error) => return Err(error),
        }
    }
    Ok(stale)
}

pub(crate) fn generated_source_marker(schema: &Schema) -> String {
    format!(
        "// Generated from schema/compiler.ron; ABI version {}.\n\n",
        schema.abi_version
    )
}
