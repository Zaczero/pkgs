//! A compilation, not the current workspace or the registering #run, owns
//! foreign-thread callbacks. Stop at a coordinator boundary; consume their
//! outcomes once, after retirement has waited for native return.
use std::fmt;

use jai_base::{
    Diagnostic, DiagnosticCascadeGroup, DiagnosticCode, DiagnosticGroupOrder, DiagnosticReport,
    DiagnosticReportRecord, DiagnosticSourceArena, DiagnosticSourceOrder, DiagnosticSourceSpan,
    DiagnosticWorkspace, Severity, TextRange,
};
use jai_vm::machine::{ExecutionSite, Program, WorkspaceIdentity};
use jai_vm::{CallbackCause, CallbackFailure};

use super::{Comptime, fault_context};
use crate::scheduler::Runner;
use crate::workspace::Workspace;
use crate::{CheckResult, SessionError, SessionStep};

impl Comptime {
    fn interruption(&self) -> Option<SessionStep> {
        if let Some(code) = self.exit {
            return Some(SessionStep::Exited(code));
        }
        self.working_machine()?
            .execution_policy()
            .callback_failed()
            .then_some(SessionStep::Interrupted)
    }

    pub(crate) fn check_running(&self) -> Result<(), SessionError> {
        if let Some(stop) = self.interruption() {
            stop.nonterminal()?;
        }
        Ok(())
    }

    pub(crate) fn step(&mut self, runner: &mut Runner<Workspace>) -> SessionStep {
        if let Some(stop) = self.interruption() {
            return stop;
        }
        let step = runner.step_until_quiescent_or_yield(self);
        if let Some(vm) = &self.vm {
            vm.machine
                .execution_policy()
                .write_callback_output(Self::write_output);
        }
        match step {
            SessionStep::Exited(_) => step,
            _ => self.interruption().unwrap_or(step),
        }
    }

    /// A body can leave admission before its native bridge publishes its
    /// outcome. Wait for the registrations and worker joins, not merely an
    /// empty active set. No source or VM service is held across this call.
    pub(crate) fn retire<T>(
        &self,
        result: Result<T, SessionError>,
        workspace: impl Fn(WorkspaceIdentity) -> Option<DiagnosticWorkspace>,
        checked: impl FnOnce(T) -> Option<CheckResult>,
    ) -> Result<T, SessionError> {
        let Some(vm) = &self.vm else { return result };
        vm.machine.finish_callbacks();
        let policy = vm.machine.execution_policy();
        policy.write_callback_output(Self::write_output);
        let outcomes = policy.take_callback_failures();
        if outcomes.is_empty() {
            return result;
        }

        let mut stop = match result {
            Err(SessionError::Terminated(previous)) => previous,
            Err(error) => {
                let mut stop = Termination::new(None);
                stop.retain_failure(error);
                stop
            },
            Ok(value) => {
                let mut stop = Termination::new(None);
                if let Some(report) = checked(value) {
                    match report.require_success() {
                        Ok(report) => stop.retain_observation(report),
                        Err(error) => stop.retain_failure(error),
                    }
                }
                stop
            },
        };
        // Reduce foreground, callbacks in delivery order, then any retained
        // observer request. Its reports keep their original disposition.
        let mut requested = self.exit;
        let mut diagnostics = Vec::new();
        for failure in outcomes {
            if let CallbackCause::Exit(code) = failure.cause {
                requested = preferred_exit(requested, Some(code));
            } else {
                let owner = failure.callback.workspace_identity().and_then(&workspace);
                diagnostics.push((diagnostic(failure), owner));
            }
        }
        stop.code = preferred_exit(requested, stop.code);
        if !diagnostics.is_empty() {
            let callbacks = SessionError::Callbacks { diagnostics };
            stop.veto_success();
            // A callback fault is the primary error when there is no authored
            // exit. An exit remains primary while all prior report order and
            // disposition stay untouched.
            if stop.code.is_none() {
                stop.reports.insert(0, callbacks);
            } else {
                stop.reports.push(callbacks);
            }
        }
        Err(SessionError::Terminated(stop))
    }
}

/// Keep the first nonzero request, or zero if it was the only status requested.
fn preferred_exit(first: Option<i32>, next: Option<i32>) -> Option<i32> {
    match first {
        None | Some(0) => next.or(first),
        Some(_) => first,
    }
}

/// A foreground exit or callback interruption. Until retirement an interruption
/// may have no reports: the native bridge has not yet returned its outcome.
#[derive(Debug)]
pub struct Termination {
    code: Option<i32>,
    reports: Vec<SessionError>,
    /// A callback fault or independently failed operation vetoes exit(0).
    /// Retained observations are rendered but do not change authored status.
    independent_failure: bool,
}

impl fmt::Display for Termination {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.code {
            Some(code) => write!(f, "compile-time code exited with status {code}"),
            None => f.write_str("compile-time callback failed"),
        }
    }
}

impl Termination {
    fn new(code: Option<i32>) -> Self {
        Self {
            code,
            reports: Vec::new(),
            independent_failure: false,
        }
    }

    /// An independent operation failed, even if its report is owned elsewhere.
    pub(crate) fn veto_success(&mut self) {
        self.independent_failure = true;
    }

    pub(crate) fn retain_failure(&mut self, error: SessionError) {
        self.veto_success();
        self.reports.push(error);
    }

    pub(crate) fn retain_observation(&mut self, checked: CheckResult) {
        if !checked.diagnostics().is_empty() {
            self.reports.push(SessionError::Check(Box::new(checked)));
        }
    }

    /// The requested status, even when a simultaneous failure disallows zero.
    pub fn requested_exit(&self) -> Option<i32> {
        self.code
    }

    /// No guest status applies to a fault alone or a zero exit accompanied by
    /// an independent failure. Retained observations do not rewrite an
    /// authored status; a nonzero request survives independent failures.
    pub fn effective_exit(&self) -> Option<i32> {
        self.code
            .filter(|&code| code != 0 || !self.independent_failure)
    }

    /// Completed checks, callback diagnostics and other errors, in display order.
    pub fn reports(&self) -> &[SessionError] {
        &self.reports
    }

    pub(crate) fn callback_diagnostics_mut(&mut self) -> impl Iterator<Item = &mut Diagnostic> {
        self.reports
            .iter_mut()
            .flat_map(|report| match report {
                SessionError::Callbacks { diagnostics } => diagnostics.as_mut_slice(),
                _ => &mut [],
            })
            .map(|(diagnostic, _)| diagnostic)
    }
}

fn diagnostic(failure: CallbackFailure) -> Diagnostic {
    let (location, trace, halt_inline) = match &failure.cause {
        CallbackCause::Exit(_) => unreachable!("exit has no diagnostic"),
        CallbackCause::Fault(fault) => (
            fault.halt_location().or(fault.location.as_ref()).cloned(),
            &fault.trace,
            fault.halt_inline_sites(),
        ),
        CallbackCause::Panic(_) => (None, &failure.trace, &[][..]),
    };
    let mut diagnostic = Diagnostic::coded(
        DiagnosticCode("CTFE"),
        Severity::Error,
        TextRange::new(0, 0),
        failure.cause.to_string(),
    );
    let site = location.or_else(|| {
        trace
            .iter()
            .rev()
            .find_map(ExecutionSite::diagnostic_source)
    });
    let registration = failure
        .registration
        .and_then(|site| site.diagnostic_source());
    if let Some(site) = site {
        diagnostic = diagnostic.with_retained_source(site);
        diagnostic.notes.extend(
            halt_inline
                .iter()
                .map(|(kind, site)| retained_note(site.clone(), fault_context::inline_note(*kind))),
        );
        let calls = fault_context::live_calls(trace, |caller| caller.diagnostic_source().is_some());
        for call in calls {
            let Some(site) = call.caller.diagnostic_source() else {
                continue;
            };
            let mut message = match call.callee_name() {
                Some(name) => format!("called `{name}` here"),
                None => "called from here".into(),
            };
            call.append_repetitions(&mut message);
            diagnostic.notes.push(retained_note(site, message));
            diagnostic.notes.extend(
                call.caller
                    .inline_sites()
                    .map(|(kind, site)| retained_note(site, fault_context::inline_note(kind))),
            );
        }
        if let Some(site) = registration {
            diagnostic
                .notes
                .push(retained_note(site, "callback registered here"));
        }
    } else if let Some(site) = registration {
        diagnostic = diagnostic.with_retained_source(site);
    }
    diagnostic
}

fn retained_note(site: DiagnosticSourceSpan, message: impl Into<String>) -> Diagnostic {
    Diagnostic::new(Severity::Note, site.range(), message).with_retained_source(site)
}

impl SessionError {
    pub(crate) fn exit(code: i32) -> Self {
        Self::Terminated(Termination::new(Some(code)))
    }

    pub(crate) fn interrupted() -> Self {
        Self::Terminated(Termination::new(None))
    }

    pub(crate) fn is_terminal(&self) -> bool {
        matches!(self, Self::Terminated(_))
    }

    pub(crate) fn retain_observation(&mut self, checked: CheckResult) {
        if let Self::Terminated(stop) = self {
            stop.retain_observation(checked);
        }
    }

    /// Preserve workspace labels in the same order as the retained source
    /// groups. Identical file numbers in different workspaces aren't aliases.
    pub fn callback_report(&self) -> Option<(DiagnosticReport, Vec<Option<DiagnosticWorkspace>>)> {
        let Self::Callbacks { diagnostics } = self else {
            return None;
        };
        let groups = diagnostics
            .iter()
            .enumerate()
            .map(|(i, (diagnostic, workspace))| {
                let order = DiagnosticGroupOrder {
                    source_order: DiagnosticSourceOrder::Unpositioned,
                    unit: None,
                    sequence: i as u64,
                };
                let group = DiagnosticCascadeGroup::new(DiagnosticReportRecord {
                    diagnostic: diagnostic.clone(),
                    source: None,
                });
                (order, group, workspace.clone())
            });
        DiagnosticReport::from_ordered_groups_with_metadata(
            DiagnosticSourceArena::default(),
            groups,
        )
    }
}
