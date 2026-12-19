#![forbid(unsafe_code)]
use std::path::PathBuf;
use std::{env, process};

fn main() {
    let mut arguments = env::args_os().skip(1);
    let check = match arguments.next() {
        None => false,
        Some(argument) if argument == "--check" => true,
        Some(argument) => {
            eprintln!("unsupported argument {argument:?}; expected --check");
            process::exit(2);
        },
    };
    if let Some(argument) = arguments.next() {
        eprintln!("unexpected argument {argument:?}");
        process::exit(2);
    }

    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let schema_path = manifest.join("../../schema/compiler.ron");
    let schema = jai_compiler_schema::load_schema(&schema_path).unwrap_or_else(|error| {
        eprintln!("cannot load {}: {error}", schema_path.display());
        process::exit(2);
    });
    let dispatch_schema_path = manifest.join("../../schema/dispatch.ron");
    let dispatch_schema = jai_compiler_schema::load_dispatch_schema(&dispatch_schema_path)
        .unwrap_or_else(|error| {
            eprintln!("cannot load {}: {error}", dispatch_schema_path.display());
            process::exit(2);
        });
    let workspace = manifest.join("../..");
    if check {
        let stale =
            jai_compiler_schema::stale_generated_artifacts(&workspace, &schema, &dispatch_schema)
                .unwrap_or_else(|error| {
                    eprintln!("cannot check generated schema artifacts: {error}");
                    process::exit(2);
                });
        if stale.is_empty() {
            return;
        }
        for path in stale {
            eprintln!("stale generated artifact: {path}");
        }
        process::exit(1);
    }

    if let Err(error) =
        jai_compiler_schema::write_generated_artifacts(&workspace, &schema, &dispatch_schema)
    {
        eprintln!("cannot update generated schema artifacts: {error}");
        process::exit(2);
    }
    eprintln!("schema artifacts regenerated");
}
