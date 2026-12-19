//! Read checked facts while the session still owns the admitted source images.
use super::*;

pub enum Inspection<'a> {
    Layout(Option<&'a str>),
    Expand,
}

/// Returns the admitted expansions even on a failed check. The caller must
/// report the diagnostics and respect `CheckResult::is_ok` after writing them.
pub fn inspect(
    path: &Path,
    config: &SessionConfig,
    view: Inspection<'_>,
) -> Result<(Vec<u8>, CheckResult), SessionError> {
    crate::build::on_compiler_stack(|| {
        let session = MultiWorkspaceSession::open(path, config)?;
        session.run_scoped(
            |session| {
                let id = WorkspaceId::BUILD;
                let mut out = Vec::new();
                if let Inspection::Layout(name) = view {
                    session.check_to_quiescence(id)?;
                    loop {
                        let scheduler = &mut session.slot_mut(id)?.runner_mut()?.scheduler;
                        let mut pending = false;
                        for key in scheduler.workspace().layout_demands(name) {
                            pending |= scheduler.demand_unpublished(key);
                        }
                        if !pending {
                            break;
                        }
                        session.check_to_quiescence(id)?;
                    }
                } else {
                    // A guest can destroy a child or take its runner to completion on
                    // its next request. Read new rows between requests, not at exit.
                    let mut cursors = Vec::new();
                    loop {
                        let step = session.step(id)?;
                        cursors.resize(
                            session.workspaces.len(),
                            crate::workspace::ExpansionCursor::default(),
                        );
                        for (slot, cursor) in session.workspaces.iter().zip(&mut cursors).skip(1) {
                            if let Some(runner) = slot.live().and_then(|slot| slot.runner.as_ref())
                            {
                                runner
                                    .scheduler
                                    .workspace()
                                    .expansions_report(&mut out, cursor);
                            }
                        }
                        if step != SessionStep::Yielded {
                            break;
                        }
                    }
                }
                let (world, checked) = session.slot_mut(id)?.take_runner()?.take_workspace();
                match view {
                    Inspection::Expand => {
                        world.expansions_report(&mut out, &mut Default::default())
                    },
                    Inspection::Layout(name) if checked.is_ok() => {
                        out = world.layout_report(name)?.into_bytes()
                    },
                    Inspection::Layout(_) => {},
                }
                Ok((out, checked))
            },
            |(_, checked)| Some(checked),
        )
    })
}

/// A source name and optional one-based number from the ambiguity listing.
#[derive(Debug, PartialEq, Eq)]
pub struct ProcedureSelector {
    pub(crate) name: String,
    pub(crate) index: Option<std::num::NonZeroUsize>,
}

impl std::str::FromStr for ProcedureSelector {
    type Err = &'static str;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        const USAGE: &str = "expected PROC or PROC:NUMBER (starting at 1)";
        let (name, index) = match text.rsplit_once(':') {
            Some((name, index)) => (name, Some(index.parse().map_err(|_| USAGE)?)),
            None => (text, None),
        };
        if name.is_empty() || name.contains(':') {
            return Err(USAGE);
        }
        Ok(Self {
            name: name.to_owned(),
            index,
        })
    }
}

/// Source ownership for an emitted procedure, independent of debug settings.
pub struct AssemblyProcedure {
    pub name: String,
    pub in_entry_file: bool,
}

/// The selected definition or all procedure symbols in the certified plan.
pub enum CodeSelection {
    Procedure(String),
    Assembly {
        path: PathBuf,
        procedures: jai_base::HashMap<String, AssemblyProcedure>,
        /// (Generated wrapper symbol, wrapped procedure symbol) for a local entry.
        wrapper: Option<(String, String)>,
    },
}

/// Resolve a selector against the very workspace and emission names that
/// produced the native plan. No selector requests a file assembly listing.
pub fn inspect_code(
    path: &Path,
    config: &SessionConfig,
    selector: Option<&ProcedureSelector>,
) -> Result<(NativeBuildPlanOutput, BuildOptions, CodeSelection), SessionError> {
    crate::build::on_compiler_stack(|| {
        let path = std::path::absolute(path).map_err(|error| SessionError::source(path, error))?;
        let session = MultiWorkspaceSession::open(&path, config)?;
        session.run_scoped(
            |session| {
                let id = WorkspaceId::BUILD;
                session.slot_mut(id)?.options.do_output = true;
                session.check_program()?;
                if session.has_errors(id)? {
                    return Err(SessionError::Check(Box::new(session.finish_check(id)?)));
                }
                if !session.slot_mut(id)?.requests_output() {
                    return Err(SessionError::Entry(
                        "workspace disabled native output".into(),
                    ));
                }
                session
                    .slot_mut(id)?
                    .set_phase(CompilationPhase::PreWriteExecutable);
                let (world, plan) = session.native_parts(id)?;
                let selection = if let Some(selector) = selector {
                    CodeSelection::Procedure(world.select_symbol(&plan.certified, selector)?)
                } else {
                    world.assembly_symbols(&plan.certified, path)?
                };
                Ok((
                    plan,
                    std::mem::take(&mut session.slot_mut(id)?.options),
                    selection,
                ))
            },
            |(plan, ..)| Some(plan.checked),
        )
    })
}
