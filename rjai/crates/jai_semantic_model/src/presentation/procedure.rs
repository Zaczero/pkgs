use std::path::Path;

use super::presentation_name;

#[derive(Clone, Copy)]
pub enum ProcedureSourceLocation<'a> {
    Source { path: Option<&'a Path>, line: usize },
    Unknown,
}

/// The source origin to use when naming a procedure in compiler output.
pub enum ProcedurePresentation<'a> {
    Named(&'a str),
    AnonymousProcedure {
        location: ProcedureSourceLocation<'a>,
    },
    CompileTimeBlock {
        location: ProcedureSourceLocation<'a>,
    },
    Initializer {
        declaration: &'a str,
    },
}

/// Render a procedure's source identity for debug information and compiler
/// diagnostics. Linker symbols remain separate from this presentation name.
pub fn procedure_presentation_name(presentation: ProcedurePresentation<'_>) -> String {
    match presentation {
        ProcedurePresentation::Named(name) => presentation_name(name).into_owned(),
        ProcedurePresentation::AnonymousProcedure { location } => {
            format!("anonymous procedure at {}", source_location_name(location))
        },
        ProcedurePresentation::CompileTimeBlock { location } => {
            format!("compile-time block at {}", source_location_name(location))
        },
        ProcedurePresentation::Initializer { declaration } => {
            format!("initializer for '{declaration}'")
        },
    }
}

fn source_location_name(location: ProcedureSourceLocation<'_>) -> String {
    match location {
        ProcedureSourceLocation::Source { path, line } => path
            .and_then(Path::file_name)
            .and_then(|name| name.to_str())
            .map_or_else(|| format!("line {line}"), |name| format!("{name}:{line}")),
        ProcedureSourceLocation::Unknown => "source location".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn presents_source_procedure_origins_without_linker_names() {
        assert_eq!(
            procedure_presentation_name(ProcedurePresentation::AnonymousProcedure {
                location: ProcedureSourceLocation::Source {
                    path: Some(Path::new("/tmp/build-42/callback.jai")),
                    line: 4,
                }
            }),
            "anonymous procedure at callback.jai:4"
        );
        assert_eq!(
            procedure_presentation_name(ProcedurePresentation::CompileTimeBlock {
                location: ProcedureSourceLocation::Source {
                    path: Some(Path::new("/tmp/build-42/program.jai")),
                    line: 8,
                }
            }),
            "compile-time block at program.jai:8"
        );
        assert_eq!(
            procedure_presentation_name(ProcedurePresentation::AnonymousProcedure {
                location: ProcedureSourceLocation::Source {
                    path: None,
                    line: 12,
                }
            }),
            "anonymous procedure at line 12"
        );
        assert_eq!(
            procedure_presentation_name(ProcedurePresentation::CompileTimeBlock {
                location: ProcedureSourceLocation::Unknown
            }),
            "compile-time block at source location"
        );
        assert_eq!(
            procedure_presentation_name(ProcedurePresentation::Initializer {
                declaration: "counter"
            }),
            "initializer for 'counter'"
        );
    }
}
