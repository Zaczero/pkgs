//! One-shot scratch evaluation. Use the same admission and effect machinery as
//! file-scope #run, without a physical entry, workspace service or publisher.
use std::ffi::OsString;
use std::fmt::Write;
use std::path::Path;

use jai_parse::{TokenKind as K, lex, quote_string_literal};

use super::{CheckResult, SessionConfig, SessionError, SessionRunner};
use crate::workspace::SourceText;

/// Extra module imports and program files visible to a snippet. Relative
/// paths use the invocation directory, including for a virtual entry.
#[derive(Debug, PartialEq, Eq)]
pub enum EvalInput {
    Import(OsString),
    Load(std::path::PathBuf),
}

const ENTRY: &str = "<eval>";

/// Execute trusted Jai code on the host. A trailing semicolon or opening
/// block, if, for or while selects statements. Otherwise print the inferred
/// local and its type via Basic, evaluating the expression exactly once.
/// No sandbox or rollback.
pub fn eval(
    text: &str,
    inputs: &[EvalInput],
    config: &SessionConfig,
) -> Result<CheckResult, SessionError> {
    // Use tokens rather than the last byte: comments may follow a statement.
    let path = Path::new(ENTRY);
    let snippet = lex(jai_base::FileId(0), text.as_bytes());
    // Do not let an unterminated literal consume the generated suffix or
    // execute any setup code when the argument itself cannot be tokenized.
    if !snippet.diagnostics().is_empty() {
        let mut diagnostics = snippet.diagnostics().to_vec();
        crate::diagnostics::apply_error_limit(&mut diagnostics, false);
        return Ok(CheckResult {
            workspace: None,
            trace_epoch: None,
            diagnostics,
            sources: vec![SourceText::snippet(path, text)],
            telemetry: Vec::new(),
            profile: None,
            max_overlap: 0,
        });
    }
    let (prefix, suffix) = match snippet.tokens().kinds() {
        [K::LBrace | K::If | K::For | K::While, ..] | [.., K::Semi, K::Eof] => ("#run {", "\n}"),
        _ => (
            "#scope_file __eval_basic :: #import \"Basic\"; #run { __eval_value := (",
            "\n); __eval_basic.print(\"%  (%)\\n\", __eval_value, type_of(__eval_value)); }",
        ),
    };
    crate::build::on_compiler_stack(|| {
        let mut runner =
            SessionRunner::start(path, config, &config.initial_build_options(), |workspace| {
                let mut roots = workspace.bootstrap(config.module_root_variable)?;
                workspace.add_extra_sources(&config.extra_sources, &mut roots)?;
                let mut setup = String::from("#import \"Basic\";\n");
                for input in inputs {
                    match input {
                        EvalInput::Import(name) => writeln!(
                            setup,
                            "#import {};",
                            quote_string_literal(name.as_encoded_bytes())
                        )
                        .unwrap(),
                        EvalInput::Load(path) => roots.push(workspace.add_build_file(path)?.1),
                    }
                }
                roots.push(
                    workspace
                        .add_named_program_source(Path::new("<eval imports>"), &setup)?
                        .1,
                );
                Ok(roots)
            })?;
        // Resolve imports and loaded files before running the snippet. An
        // explicit exit in the snippet must not hide a failed prerequisite.
        let mut entry = None;
        let outcome = runner.drain().and_then(|()| {
            if runner.scheduler.has_errors() || runner.scheduler.workspace().has_errors() {
                return Ok(());
            }
            entry = Some(
                runner
                    .scheduler
                    .admit(|workspace| workspace.add_snippet(path, prefix, text, suffix))?,
            );
            runner.drain()
        });
        let mut outcome = runner.comptime.retire(outcome, |_| None, |_| None);
        // An explicit exit does not settle placeholders, but it must retain
        // diagnostics already issued, with the same coordinates as success.
        let mut result = if outcome.is_ok() {
            runner.take_workspace().1
        } else {
            runner.into_report().1
        };
        if let Some(entry) = entry {
            // Present only the argument. Errors at synthetic delimiters (e.g.
            // a missing operand) point at the corresponding end of the input.
            let offset = |offset: u32| {
                offset
                    .saturating_sub(prefix.len() as u32)
                    .min(text.len() as u32)
            };
            let project = |range: &mut jai_base::TextRange| {
                range.start = offset(range.start);
                range.end = offset(range.end);
            };
            SourceText::project_snippet(&mut result.sources, entry, text, project);
            if let Err(SessionError::Terminated(stop)) = &mut outcome {
                for diagnostic in stop.callback_diagnostics_mut() {
                    SourceText::project_callback(&result.sources, diagnostic, entry, project);
                }
            }
            for diag in &mut result.diagnostics {
                for (id, range) in diag.location.iter_mut().chain(
                    diag.notes
                        .iter_mut()
                        .filter_map(|note| note.location.as_mut()),
                ) {
                    if *id == entry {
                        project(range);
                    }
                }
            }
        }
        if let Err(mut error) = outcome {
            error.retain_observation(result);
            return Err(error);
        }
        Ok(result)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> SessionConfig {
        SessionConfig {
            module_dirs: vec![Path::new(env!("CARGO_MANIFEST_DIR")).join("../../modules")],
            ..Default::default()
        }
    }

    #[test]
    fn evaluates_in_memory_sources_and_returns_the_guest_status() {
        let mut config = config();
        config
            .extra_sources
            .push(("defs.jai".into(), "status :: 23;".into()));
        let error = eval("exit(status); // guest status", &[], &config).unwrap_err();
        assert!(
            matches!(&error, SessionError::Terminated(stop) if stop.requested_exit() == Some(23)),
            "{error:?}"
        );
    }

    #[test]
    fn diagnostic_uses_argument_bytes() {
        let text = "1 +\n  nope";
        let result = eval(text, &[], &config()).unwrap();
        assert!(!result.is_ok());
        let (id, range) = result.diagnostics()[0].location.unwrap();
        assert_eq!(result.source_bytes(id).unwrap(), text.as_bytes());
        assert_eq!(range, jai_base::TextRange::new(6, 10));
    }
}
