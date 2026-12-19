//! Serial source and compile-time effects. An effect parks before performing
//! it if a pure or earlier effect prerequisite still has no terminal fact.

use jai_check::body::LocalView;
use jai_check::{
    ConstExpressionInput, ExpectedType, LocalImport, LookupAnswer, LookupKind, LookupRequest,
    LookupSite, check_const_expression,
};
use jai_core::DiagSink;
use jai_intern::{ConstView, ModuleKey, PolyArg, PolyArgsId};
use jai_ir::ModuleParameterGroup::{Instance, Program};
use jai_ir::{
    ConditionalBranch, MandatoryKind, ModuleDirectiveOperand, ModulePathKind, ROOT_SYNTAX_CONTEXT,
};
use jai_lower_jir::{CtfePlan, LowerError, prepare_ctfe_with_types};

use super::*;
use crate::ctfe::fault_context;

struct ArgumentSlots<'a> {
    parameters: Vec<(jai_ir::ModuleParameter, Option<BranchId>)>,
    slots: Vec<Option<&'a jai_ir::ModuleArgument>>,
    guarded: bool,
}

#[derive(Default)]
struct ModuleInputs {
    normalized: Option<PolyArgsId>,
    guarded: Option<parameters::Overrides>,
    bindings: Map<SymId, (ConstId, TypeId)>,
}

/// Only a name-shaped bare module import introduces an implicit qualifier.
fn bare_import_qualifier(name: &str) -> Option<SymId> {
    let (&first, rest) = name.as_bytes().split_first()?;
    if !(first.is_ascii_alphabetic() || first == b'_')
        || !rest
            .iter()
            .all(|&byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        return None;
    }
    Some(SymId::intern(name))
}

impl Workspace {
    pub(crate) fn begin_intercept(&mut self, flags: jai_comptime_protocol::CompilerInterceptFlags) {
        // The private observer consumes an already captured finite batch.
        // It must not replace the live source subscription of a build plugin.
        if self.guest_code.stock_batch {
            return;
        }
        self.intercept = Some(SourceIntercept {
            signatures: flags
                .contains(jai_comptime_protocol::CompilerInterceptFlags::PROCEDURE_SIGNATURES)
                .then(Vec::new),
            interest: flags.typechecked_interest(),
            specialized_bodies: flags
                .contains(jai_comptime_protocol::CompilerInterceptFlags::SPECIALIZED_BODIES),
            skip_imports: flags
                .contains(jai_comptime_protocol::CompilerInterceptFlags::SKIP_IMPORTS),
            events: Vec::new(),
        });
    }

    pub(crate) fn take_intercept_events(&mut self) -> Option<Vec<crate::session::CompilerMessage>> {
        Some(std::mem::take(&mut self.intercept.as_mut()?.events))
    }

    pub(crate) fn end_intercept(&mut self) -> jai_base::HashSet<SymId> {
        if self.guest_code.stock_batch {
            return Default::default();
        }
        self.intercept = None;
        std::mem::take(&mut self.intercept_names)
    }

    /// Publish at the owning facet transition, so a later quiescent wave (for
    /// example after `add_build_string`) cannot replay older declarations.
    /// Preserve the issuing facet; only a guest requesting its graph pays for projection.
    pub(super) fn publish_typechecked(&mut self, key: FacetKey, value: &Value) {
        if let Some(sub) = &mut self.intercept
            && let Some(signatures) = &mut sub.signatures
        {
            if sub
                .interest
                .contains(jai_comptime_protocol::TypecheckedInterest::PROCEDURE_HEADERS)
                && let (FacetKey::Header(HeaderKey::Decl(def)), Value::Header(header)) =
                    (key, value)
                && (matches!(header.as_ref(), Header::Procedure(p) if !p.generic)
                    || matches!(header.as_ref(), Header::Alias(_))
                        && self.defs[def].kind == DeclKind::Alias)
            {
                signatures.push(def);
            }
        } else if let Some(sub) = &self.intercept
            && let Some(message) = self.typechecked_event(key, value, sub, false)
        {
            self.intercept
                .as_mut()
                .expect("live subscription")
                .events
                .push(message);
        }
        if let Value::Body(_) = value
            && let Some((crate::checks::AutomaticCheck::Stock, sub)) = &self.observer
            && let Some(message) = self.typechecked_event(key, value, sub, true)
        {
            self.observer
                .as_mut()
                .expect("stock observer")
                .1
                .events
                .push(message);
        }
    }

    /// Consume exactly this frontier, including unavailable candidates. Apply
    /// the same import, source and note selection as for immediate delivery.
    pub(crate) fn take_signature_events(&mut self, failed: bool) -> Vec<crate::CompilerMessage> {
        let Some(sub) = &mut self.intercept else {
            return Vec::new();
        };
        let Some(ids) = &mut sub.signatures else {
            return Vec::new();
        };
        let ids = std::mem::take(ids);
        if failed {
            return Vec::new();
        }
        let sub = self.intercept.as_ref().expect("signature subscription");
        ids.into_iter()
            .filter_map(|def| {
                let key = FacetKey::Header(HeaderKey::Decl(def));
                let Some(FacetSlot::Ready(value)) = self.facets.get(key) else {
                    unreachable!("terminal header collected on publication")
                };
                self.typechecked_event(key, value, sub, false)
            })
            .collect()
    }

    // Project the selected declaration, not a second lookup in the caller's
    // scope. This is target metadata; never open a file or load a host image.
    fn reflected_library(&self, handle: LibraryHandle) -> Vec<u8> {
        use jai_semantic_model::{LinkerLibraryIdentity, ResolvedLibraryRequest, TargetOs};
        let library = self.selected_library(handle);
        match &library.identity {
            ResolvedLibraryRequest::External(
                LinkerLibraryIdentity::LogicalName(name)
                | LinkerLibraryIdentity::SystemFilename(name),
            ) => name.as_bytes().to_vec(),
            ResolvedLibraryRequest::External(
                LinkerLibraryIdentity::Path(path)
                | LinkerLibraryIdentity::PreferArchive(path)
                | LinkerLibraryIdentity::ImportLibrary(path),
            ) => {
                // A project stem can denote an import library on the link line.
                // Reflect its runtime image, but never reinterpret a named archive.
                let runtime_name = library.spec.project_stem().and_then(|stem| {
                    let suffix = match self.target.os() {
                        TargetOs::Windows => ".dll",
                        TargetOs::Linux => ".so",
                        TargetOs::Macos if std::path::Path::new(stem).extension().is_some() => {
                            ".dylib"
                        },
                        TargetOs::Macos | TargetOs::Wasm => return None,
                    };
                    Some(format!("{stem}{suffix}"))
                });
                match runtime_name {
                    Some(name) => path
                        .with_file_name(name)
                        .into_os_string()
                        .into_encoded_bytes(),
                    None => path.as_os_str().as_encoded_bytes().to_vec(),
                }
            },
            // A bundled key is not a dynamic loader name.
            ResolvedLibraryRequest::Bundled(_) => Vec::new(),
        }
    }

    fn typechecked_event(
        &self,
        key: FacetKey,
        value: &Value,
        subscription: &SourceIntercept,
        stock: bool,
    ) -> Option<crate::CompilerMessage> {
        use jai_comptime_protocol::{
            CompilerMessagePayload, TypecheckedCodeEntryData, TypecheckedInterest,
            TypecheckedProcedureHeaderData, TypecheckedProcedureHeaderLocation,
        };
        let SourceIntercept {
            interest,
            specialized_bodies,
            skip_imports,
            ..
        } = subscription;
        if interest.is_empty() {
            return None;
        }
        let def = match (key, value) {
            (FacetKey::Header(HeaderKey::Decl(def)), Value::Header(_)) => def,
            (FacetKey::Body(proc, _), Value::Body(_)) => {
                if !interest.contains(TypecheckedInterest::PROCEDURE_BODIES) {
                    return None;
                }
                // Keep the instance facet: two calls at the same authored
                // position can resolve to different providers and types.
                match self.procs[proc].origin {
                    ProcOrigin::Declaration(def) => def,
                    ProcOrigin::Specialized(id) if *specialized_bodies => self.instances[id].def,
                    _ => return None,
                }
            },
            (FacetKey::AggregateShape(id), Value::Shape(_)) => {
                let &def = self.nominal_defs.get(&id)?;
                if self.defs[def]
                    .nominal
                    .is_none_or(|(authored, _)| authored != id)
                {
                    return None;
                }
                def
            },
            (FacetKey::Value(def), Value::Global(_) | Value::Const(..)) => def,
            _ => return None,
        };
        let decl = self.defs[def];
        if *skip_imports && !self.is_program_file(decl.file) {
            return None;
        }
        if matches!(value, Value::Header(h) if matches!(h.as_ref(),Header::Procedure(_)))
            && !interest.contains(TypecheckedInterest::PROCEDURE_HEADERS)
        {
            return None;
        }
        let authored = decl.authored?;
        let (header, is_struct) = match value {
            Value::Header(header) => match header.as_ref() {
                Header::Procedure(header) => (Some(header), false),
                // A constant/global's value and an aggregate's shape carry
                // their completed check, not their early lookup header.
                Header::Alias(_) if decl.kind == DeclKind::Alias => (None, false),
                _ => return None,
            },
            Value::Shape(_) => (
                None,
                matches!(decl.kind, DeclKind::Struct | DeclKind::Union),
            ),
            Value::Const(..) if decl.kind == DeclKind::Alias => return None,
            _ => (None, false),
        };
        let include_struct = is_struct && interest.contains(TypecheckedInterest::STRUCTS);
        let is_body = matches!(value, Value::Body(_));
        let include_decl = !is_body && interest.contains(TypecheckedInterest::DECLARATIONS);
        let alias_signature = subscription.signatures.is_some() && header.is_none();
        if !is_body && !include_decl && !include_struct && header.is_none() && !alias_signature {
            return None;
        }
        if stock
            && let Value::Body(body) = value
            && !self.check_candidate(body)
        {
            return None;
        }
        let source = self.source(decl.file);
        // Virtual Compiler ABI records and the implicit startup modules are
        // implementation details, not authored target declarations.
        let owner = self.owning_module(self.files[decl.file].module);
        if owner != PROGRAM
            && (self.is_bootstrap_module(owner)
                || self.compiler_file == Some(self.files[decl.file].file))
        {
            return None;
        }
        let row = source
            .outline_ir()
            .outline()
            .declaration(authored)
            .expect("authored declaration");
        if !interest.contains(TypecheckedInterest::UNNOTED) && row.notes().is_empty() {
            return None;
        }
        let notes: Vec<_> = row
            .notes()
            .iter()
            .map(|note| source.bytes[note.start as usize..note.end as usize].to_vec())
            .collect();
        let captured = &self.source_capture(decl.file).source;
        let start = captured.lines.position(decl.span.start);
        let end = captured.lines.position(decl.span.end);
        let location = Some(TypecheckedProcedureHeaderLocation {
            fully_pathed_filename: source.path.as_os_str().as_encoded_bytes().to_vec(),
            l0: i64::from(start.line) + 1,
            c0: i64::from(start.column) + 1,
            l1: i64::from(end.line) + 1,
            c1: i64::from(end.column) + 1,
        });
        let name = decl.name.as_str().as_bytes().to_vec();
        let mut payload = CompilerMessagePayload::default();
        if let Some(header) = header {
            payload
                .procedure_headers
                .push(TypecheckedProcedureHeaderData {
                    name: name.clone(),
                    foreign_library: header
                        .foreign()
                        .and_then(|f| f.library)
                        .map(|handle| self.reflected_library(handle))
                        .unwrap_or_default(),
                    foreign_symbol: header
                        .foreign()
                        .map(|f| {
                            f.symbol
                                .as_deref()
                                .unwrap_or_else(|| decl.name.as_str())
                                .as_bytes()
                                .to_vec()
                        })
                        .unwrap_or_default(),
                    argument_count: header.params.len(),
                    notes: notes.clone(),
                    location: location.clone(),
                    ..Default::default()
                });
        } else if alias_signature {
            let id = self.event_signature(key)?;
            if !jai_codetree::has_procedure_header(source.outline_ir(), authored) {
                return None;
            }
            payload
                .procedure_headers
                .push(TypecheckedProcedureHeaderData {
                    name: name.clone(),
                    argument_count: self.pool.proc_sig(id).params.len(),
                    notes: notes.clone(),
                    location: location.clone(),
                    ..Default::default()
                });
        }
        let entry = TypecheckedCodeEntryData {
            name,
            location,
            notes,
            ..Default::default()
        };
        if include_decl {
            payload.declarations.push(entry.clone());
        }
        if is_body {
            payload.procedure_bodies.push(entry);
        } else if include_struct {
            payload.structs.push(entry);
        }
        Some(crate::CompilerMessage::Typechecked {
            payload: Box::new(payload),
            facet: key,
            declaration: def,
        })
    }

    pub(super) fn effect(
        &mut self,
        ctfe: &mut Comptime,
        task: Task,
        opened: &mut Opened,
    ) -> Report {
        match task.key {
            FacetKey::FileIndex(id) => {
                if let Err(wait) = self.prepare_parameters(self.files[id].file, Some(id)) {
                    return self.wait(wait, task.span);
                }
                let mut report = self.expose_common_code(task, id);
                if !matches!(report.outcome, Outcome::Ready(_)) {
                    return report;
                }
                report.demands = self.index_file(id);
                report
            },
            FacetKey::ModuleInstance(id) => {
                if let Some(unit) = self.module_root_files.get(&id).copied() {
                    let input = FacetKey::FileIndex(unit);
                    if !matches!(self.facets.get(input), Some(FacetSlot::Ready(_))) {
                        return self.wait(input.into(), task.span);
                    }
                }
                Outcome::Ready(Value::Module(self.modules[id].exports)).into()
            },
            FacetKey::ScopeMutator(id) => self.mutation(task, id, opened),
            FacetKey::ComptimeEval(EvalKey::Site(id)) => self.evaluate(ctfe, task, id),
            FacetKey::ModifyHook(key) => self.evaluate_modify(ctfe, task, key),
            _ => self.unsupported(task, format!("no serial producer for {:?}", task.key)),
        }
    }

    pub(crate) fn park_code(
        &mut self,
        task: Task,
        dependency: FacetKey,
        mut wait: Box<crate::ctfe::CodeWait>,
    ) -> Report {
        let mut report = self.wait(dependency.into(), task.span);
        if matches!(report.outcome, Outcome::Blocked(WaitTarget::Facet(_), _)) {
            let (crate::ctfe::CodeWait::Eval { read, .. }
            | crate::ctfe::CodeWait::Modify { read, .. }) = &mut *wait;
            report.demands = std::mem::take(&mut read.demands);
            assert!(
                self.pending_evaluations
                    .insert(task.key, PendingEvaluation::Code(wait))
                    .is_none()
            );
        }
        report
    }

    // Resolve workspace-local handles before discarding the checked program.
    // A provider is required only when lowering actually reaches the call.
    pub(crate) fn lowering_diagnostic(&self, error: &LowerError) -> Option<Diag> {
        if let LowerError::Data(error) = error
            && let Some((root, code)) = error.retained_reference_diagnostic()
            && let Some((file, span)) = self.no_reset_globals.iter().find_map(|&def| {
                let global = self.global(def)?;
                if global.symbol != root {
                    return None;
                }
                self.declaration_location(def)
            })
        {
            return Some(diagnostic(file, span, code, error.message()));
        }
        if let LowerError::InvalidEntryCall(site) = error {
            return Some(diagnostic(
                site.file,
                site.range,
                "INVALID_ENTRY_CALL",
                error.to_string(),
            ));
        }
        if let LowerError::InvalidNoCallBody(site) = error {
            return Some(diagnostic(
                site.file,
                site.range,
                "INVALID_NO_CALL_BODY",
                error.to_string(),
            ));
        }
        if let &LowerError::InvalidHostedEntry(FacetKey::Body(proc, _)) = error {
            let def = self.authored_definition(self.procs[proc].origin)?;
            let (file, span) = self.declaration_location(def)?;
            let mut diag = diagnostic(file, span, "INVALID_HOSTED_ENTRY", error.to_string());
            let name = self.defs[def].name;
            diag.notes.push(jai_core::DiagNote::help(format!(
                "use `{name} :: ()` or `{name} :: () -> s32` for an exit status"
            )));
            return Some(diag);
        }
        if let &LowerError::NativeCompilerCall {
            proc,
            fragment,
            span,
        } = error
        {
            let source = self.debug_source(fragment)?;
            let def = self.authored_definition(self.procs[proc].origin)?;
            let name = self.defs[def].name.as_str();
            return Some(diagnostic(
                source.source.id,
                span,
                "NATIVE_COMPILER_CALL",
                format!("`{name}` is only available during compile-time execution"),
            ));
        }
        let &LowerError::UnregisteredCompilerCall {
            proc,
            fragment,
            span,
        } = error
        else {
            return None;
        };
        let def = self.authored_definition(self.procs[proc].origin)?;
        let name = self.defs[def].name.as_str();
        let declaration = self.declaration_location(def)?;
        let site = self
            .debug_source(fragment)
            .map(|source| (source.source.id, span));
        let (file, span) = site.unwrap_or(declaration);
        let mut diag = diagnostic(
            file,
            span,
            "UNREGISTERED_COMPILER_CALL",
            format!("no compiler operation is registered for `{name}`"),
        );
        if site.is_some() {
            diag.notes.push(jai_core::DiagNote::note(
                Some(declaration),
                "declared with #compiler here",
            ));
        }
        diag.notes.push(jai_core::DiagNote::help(
            "import the module that provides this operation or implement an ordinary procedure without #compiler",
        ));
        Some(diag)
    }

    pub(super) fn lowering_report(&mut self, error: &LowerError, task: Task) -> Option<Report> {
        if let Some(diag) = self.lowering_diagnostic(error) {
            return Some(Outcome::error(diag).into());
        }
        let (key, siblings) = error.missing_facets()?;
        if matches!(self.facets.get(key), Some(FacetSlot::Ready(_))) {
            return None;
        }
        let mut report = self.wait(key.into(), task.span);
        if matches!(report.outcome, Outcome::Blocked(WaitTarget::Facet(_), _))
            && let Some(work) = super::native_demands::NativeDemands::methods(error)
        {
            self.pending_evaluations
                .insert(task.key, PendingEvaluation::Methods(Box::new(work)));
        }
        report.demands.extend_from_slice(siblings);
        Some(report)
    }

    /// Discover transitive method signatures before rebuilding the executable.
    /// A pending VM or completed hook never enters this pre-execution walk.
    pub(super) fn prepare_methods(
        &mut self,
        task: Task,
        mut work: Box<super::native_demands::NativeDemands>,
    ) -> Option<Report> {
        let mut keys = work.next_batch(self);
        let first = keys.pop()?;
        work.revisit(std::iter::once(first).chain(keys.iter().copied()));
        self.pending_evaluations
            .insert(task.key, PendingEvaluation::Methods(work));
        let mut report = self.wait(first.into(), task.span);
        report.demands = keys;
        Some(report)
    }

    fn evaluate(&mut self, ctfe: &mut Comptime, task: Task, id: EvalId) -> Report {
        match self.pending_evaluations.remove(&task.key) {
            Some(PendingEvaluation::Methods(work)) => {
                if let Some(report) = self.prepare_methods(task, work) {
                    return report;
                }
            },
            Some(PendingEvaluation::ModifyOutputs(_)) => {
                unreachable!("only #modify projects bindings")
            },
            None => {},
            Some(PendingEvaluation::Code(wait)) => {
                let crate::ctfe::CodeWait::Eval { read, types, remap } = *wait else {
                    unreachable!("eval owns the wait")
                };
                let step = ctfe.run_stop(Ok(read.into_stop()), types, &remap, self);
                return self.eval_step(task, step);
            },
        }
        let eval = self.evaluations[id];
        let entry = self.proc_facet(eval.proc);
        let Some(ready) = LowerFacts::body(self, entry) else {
            // Only the local run's own entry can defer it. A metadata
            // dependency discovered after execution starts cannot.
            let report = self.wait(entry.into(), task.span);
            if matches!(eval.source, EvalSource::Local { .. })
                && let Outcome::Blocked(WaitTarget::InferenceInput(owner, name), _) = report.outcome
            {
                return Outcome::InferenceInput(owner, name).into();
            }
            return report;
        };
        // File roots may have no downstream reader. Validate before executing
        // the producer, even when the VM could return the entire tuple.
        let usage = match eval.source {
            EvalSource::Mandatory(root) => root.kind.run_use().expect("admitted #run"),
            EvalSource::Local { run_use, .. } => run_use,
        };
        let jai_check::BodyResult::Run(run) = ready.body.result else {
            unreachable!("checked evaluation body")
        };
        if let Some((message, help)) = run.unused_result(&self.pool, usage) {
            let mut diag = diagnostic(task.file, task.span, "JAI_CHECK", message);
            diag.notes.push(help);
            return Outcome::error(diag).into();
        }
        let types = self.pool.proc_sig(ready.signature).returns.clone();
        if let EvalSource::Local { request, .. } = eval.source
            && request.kind != jai_check::LocalRunKind::Ordinary
            && !matches!(types.as_slice(), [TypeId::STRING | TypeId::CODE])
        {
            // Invalid generators must not execute even when their first result
            // could be interpreted as source text or an opaque Code handle.
            return Outcome::error(diagnostic(
                task.file,
                task.span,
                "CTFE_INSERT",
                "#insert generator must return exactly one string or Code value".into(),
            ))
            .into();
        }
        if !matches!(
            self.ctfe_context,
            super::native_demands::ContextDemands::Complete
        ) && ready.body.requires_context
            && let Some(nominal) = self.abi_nominal(AbiType::Context)
        {
            let mut context = std::mem::take(&mut self.ctfe_context);
            let mut required = context.pending(self, nominal);
            self.ctfe_context = context;
            if let Some(first) = required.pop() {
                let mut report = self.wait(first.into(), task.span);
                report.demands = required;
                return report;
            }
        }
        if ctfe.yield_workspace && self.compiler_file.is_some() {
            let mut required = SmallVec::<[_; 5]>::new();
            for &name in COMPILER_MESSAGE_RECORDS {
                if let Some(nominal) = self.abi_nominal(AbiType::Descriptor(name)) {
                    let key = FacetKey::AggregateShape(nominal);
                    if !matches!(self.facets.get(key), Some(FacetSlot::Ready(_))) {
                        required.push(key);
                    }
                }
            }
            if self.abi_nominal(AbiType::TypeInfo).is_some() {
                for name in super::native_demands::reflection_descriptors() {
                    let facet = match self.preload_descriptor(name) {
                        Ok(Some(nominal)) => FacetKey::AggregateShape(nominal),
                        Ok(None) => continue,
                        Err(owner) => owner,
                    };
                    if !matches!(self.facets.get(facet), Some(FacetSlot::Ready(_)))
                        && !required.contains(&facet)
                    {
                        required.push(facet);
                    }
                }
            }
            if let Some(first) = required.pop() {
                let mut report = self.wait(first.into(), task.span);
                report.demands.extend(required);
                return report;
            }
        }
        if let Some(result) = self.try_batched_eval(ctfe, task, id, entry, &types) {
            return result;
        }
        #[cfg(test)]
        {
            self.ctfe_preparations += 1;
        }
        let (certified, remap) = match self.prepare_ctfe(|inputs, publisher| {
            prepare_ctfe_with_types(&CtfePlan { entry }, inputs, &[], publisher)
        }) {
            Ok(prepared) => prepared,
            Err(error) if let Some(report) = self.lowering_report(&error, task) => {
                return report;
            },
            Err(error) => {
                return Outcome::error(diagnostic(
                    task.file,
                    task.span,
                    "CTFE_PREPARE",
                    error.to_string(),
                ))
                .into();
            },
        };
        let step = ctfe.call(certified, self.target, types, self, &remap);
        self.eval_step(task, step)
    }

    fn eval_step(&mut self, task: Task, step: crate::ctfe::RunStep) -> Report {
        match step {
            crate::ctfe::RunStep::Blocked(key, wait) => self.park_code(task, key, wait),
            crate::ctfe::RunStep::Returned(value) => self.finish_eval(task, value),
            crate::ctfe::RunStep::Waiting(pending) => Outcome::VmWait(pending).into(),
        }
    }

    /// Co-prepare only adjacent, already checked mandatory sites. Other
    /// roots cannot introduce a wait or diagnostic at this site: preparation
    /// failure falls back to the single requested entry. Do not pre-place
    /// workspace storage, share foreign authority, or speculate host effects.
    fn try_batched_eval(
        &mut self,
        ctfe: &mut Comptime,
        task: Task,
        id: EvalId,
        entry: FacetKey,
        types: &SmallVec<[TypeId; 2]>,
    ) -> Option<Report> {
        if !matches!(self.evaluations[id].source, EvalSource::Mandatory(_)) {
            return None;
        }
        if !self
            .ctfe_batch
            .as_ref()
            .is_some_and(|batch| batch.data.entry(entry).is_some())
        {
            // A rejected cohort (e.g. global writes or a missing callee) should
            // not re-lower every overlapping suffix before using the single entry.
            if id.index() < self.next_ctfe_cohort {
                return None;
            }
            let entries: Vec<_> = (id.index()..self.evaluations.len())
                .take(32)
                .map(|i| self.evaluations[EvalId::from_u32(i as u32)])
                .take_while(|eval| matches!(eval.source, EvalSource::Mandatory(_)))
                .map(|eval| self.proc_facet(eval.proc))
                .take_while(|&key| {
                    matches!(self.facets.get(key), Some(FacetSlot::Ready(Value::Body(_))))
                })
                .collect();
            if entries.len() < 2 {
                return None;
            }
            self.next_ctfe_cohort = id.index() + entries.len();
            let (program, data) = self
                .prepare_ctfe(|inputs, publisher| {
                    jai_lower_jir::prepare_ctfe_entries(&entries, inputs, publisher)
                })
                .ok()?;
            if data.frontier_sensitive()
                || !entries.iter().all(|&facet| {
                    program
                        .effects(data.entry(facet).unwrap())
                        .is_some_and(|summary| {
                            summary.effects.iter().all(|e| {
                                matches!(
                                    e,
                                    jai_jir::Effect::ReadMemory
                                        | jai_jir::Effect::WriteMemory
                                        | jai_jir::Effect::Allocate
                                )
                            })
                        })
                })
            {
                return None;
            }
            self.ctfe_batch = Some(crate::ctfe::PreparedEntries {
                program: std::sync::Arc::new(program),
                data,
                remaining: entries.len(),
            });
            #[cfg(test)]
            {
                self.ctfe_preparations += 1;
            }
        }
        let mut batch = self.ctfe_batch.take()?;
        let step = ctfe.call_entry(&batch, entry, self.target, types.clone(), self);
        batch.remaining -= 1;
        if matches!(&step, crate::ctfe::RunStep::Returned(Ok(_))) && batch.remaining != 0 {
            self.ctfe_batch = Some(batch);
        }
        Some(self.eval_step(task, step))
    }

    pub(crate) fn finish_eval(
        &self,
        task: Task,
        value: Result<Box<[jai_check::RunResult]>, crate::ctfe::CallError>,
    ) -> Report {
        use crate::ctfe::CallError;
        match value {
            Ok(results) => Outcome::Ready(Value::Run(results)).into(),
            Err(CallError::Exited(code)) => Outcome::Exited(code).into(),
            Err(CallError::Interrupted) => Outcome::Interrupted.into(),
            Err(CallError::Fault(error)) => {
                Outcome::error(self.ctfe_fault(task, "CTFE", "#run", error)).into()
            },
        }
    }

    /// Only project spans belonging to this workspace's admitted bytes. A
    /// file number alone is local to the workspace that issued the program.
    pub(super) fn ctfe_fault(
        &self,
        task: Task,
        code: &'static str,
        directive: &str,
        fault: jai_vm::machine::Fault,
    ) -> Diag {
        let local = |site: &jai_base::DiagnosticSourceSpan| {
            let file = &site.source().source;
            let source = self.sources.get(file.id.0 as usize)?;
            std::sync::Arc::ptr_eq(&source.bytes, &file.source).then_some((file.id, site.range()))
        };
        let root = (task.file, task.span);
        let inline_note = |kind, span: &jai_base::DiagnosticSourceSpan| {
            Some(jai_core::DiagNote::note(
                Some(local(span)?),
                fault_context::inline_note(kind),
            ))
        };
        let mut notes = Vec::new();
        let promoted = fault.trace.iter().rev().nth(1).and_then(|caller| {
            use jai_vm::machine::{FaultKind, ProgramBehaviorKind};
            let FaultKind::ProgramBehavior(kind) = fault.kind else {
                return None;
            };
            // Report invalid inputs (including null option pointers) at the
            // call, not at a field access inside the bundled Compiler module.
            // Direct operations in user code already point to the right call.
            if matches!(
                kind,
                ProgramBehaviorKind::CompilerInput | ProgramBehaviorKind::NullDereference
            ) {
                let (file, _) = local(fault.halt_location()?)?;
                if Some(file) != self.compiler_file {
                    return None;
                }
                let primary = local(&caller.diagnostic_source()?)?;
                notes.extend(
                    caller
                        .inline_sites()
                        .filter_map(|(kind, site)| inline_note(kind, &site)),
                );
                return Some(primary);
            }
            // The stock callback is entered by the expanded Basic.assert call.
            if kind != ProgramBehaviorKind::Assertion {
                return None;
            }
            let (file, _) = local(&caller.diagnostic_source()?)?;
            if !self.sources[file.0 as usize].stock_basic {
                return None;
            }
            let mut sites = caller.inline_sites();
            let primary = sites.find_map(|(kind, site)| match kind {
                jai_jir::InlineKind::Expansion => local(&site),
                _ => None,
            })?;
            // Promote only the assert call, not its enclosing user expansions.
            notes.extend(sites.filter_map(|(kind, span)| inline_note(kind, &span)));
            Some(primary)
        });
        let primary = fault
            .halt_location()
            .or(fault.location.as_ref())
            .and_then(local)
            .unwrap_or(root);
        let primary = promoted.unwrap_or(primary);
        if promoted.is_none() {
            notes.extend(
                fault
                    .halt_inline_sites()
                    .iter()
                    .filter_map(|(kind, span)| inline_note(*kind, span)),
            );
        }
        let detail = fault.into_detail();
        let mut diag = diagnostic(primary.0, primary.1, code, detail.message);
        diag.notes = notes;
        // Promotion consumes the first edge, not its whole repetition group.
        let trace = if promoted.is_some() {
            &detail.trace[..detail.trace.len() - 1]
        } else {
            &detail.trace
        };
        let source = |caller: &jai_vm::machine::ExecutionSite| {
            caller.diagnostic_source().as_ref().and_then(local)
        };
        let mut calls =
            fault_context::live_calls(trace, |caller| source(caller).is_some()).peekable();
        while let Some(call) = calls.next() {
            let Some(site) = source(call.caller) else {
                continue;
            };
            // Merge only the call that is itself the entire directive operand.
            let direct = calls.peek().is_none()
                && call.count == 1
                && site.0 == root.0
                && call.caller.inline_sites().next().is_none()
                && match task.key {
                    FacetKey::ComptimeEval(EvalKey::Site(eval)) => {
                        let body = self.procs[self.evaluations[eval].proc].body;
                        self.fragments.get(body.to_u32()).is_some_and(|fragment| {
                            matches!(fragment.root(), jai_ir::FragmentRoot::Expression(expr) if fragment.expr_span(expr) == site.1)
                        })
                    },
                    _ => false,
                };
            let mut message = match call.callee_name() {
                Some(name) => {
                    let mut note = if direct {
                        format!("called `{name}` while evaluating this `{directive}`")
                    } else {
                        format!("called `{name}` here")
                    };
                    if let Some(proc) = self
                        .descriptor_publisher
                        .ctfe_procedure(&self.lower_inputs(), call.callee.body())
                    {
                        self.append_instance_bindings(proc, &mut note);
                    }
                    note
                },
                None if direct => format!("while evaluating this `{directive}`"),
                None => "called from here".into(),
            };
            if direct {
                diag.notes
                    .push(jai_core::DiagNote::note(Some(root), message));
                return diag;
            }
            call.append_repetitions(&mut message);
            diag.notes
                .push(jai_core::DiagNote::note(Some(site), message));
            diag.notes.extend(
                call.caller
                    .inline_sites()
                    .filter_map(|(kind, span)| inline_note(kind, &span)),
            );
        }
        if primary != root {
            diag.notes.push(jai_core::DiagNote::note(
                Some(root),
                format!("while evaluating this `{directive}`"),
            ));
        }
        diag
    }

    fn mutation(&mut self, task: Task, id: MutatorId, opened: &mut Opened) -> Report {
        let mutation = self.mutations[id];
        let mut report = match mutation.root.kind {
            MandatoryKind::Import | MandatoryKind::HostImport | MandatoryKind::Load => {
                self.module_directive(task, id, mutation)
            },
            MandatoryKind::CompileConditional => self.conditional(task, mutation),
            MandatoryKind::Assert => {
                let key = self.proc_facet(mutation.assertion.expect("assertion has a check body"));
                match self.facets.get(key) {
                    Some(FacetSlot::Ready(_)) => Outcome::Ready(Value::Unit).into(),
                    _ => self.wait(key.into(), task.span),
                }
            },
            MandatoryKind::ModuleParameters => self.module_parameters(task, mutation),
            MandatoryKind::ContextContribution => self.context_contribution(task, id, mutation),
            MandatoryKind::Placeholder
            | MandatoryKind::InvalidFileStatement(_)
            | MandatoryKind::InvalidRunModifier
            | MandatoryKind::InvalidImport
            | MandatoryKind::InvalidImportBinding
            | MandatoryKind::InvalidImportArity
            | MandatoryKind::ExcessType
            | MandatoryKind::Discard(_) => {
                unreachable!("handled at admission")
            },
            MandatoryKind::ProgramExport => self.program_export(task, mutation),
            MandatoryKind::Using => self.file_using(task, mutation),
            MandatoryKind::Insert => self.file_insert(task, mutation),
            MandatoryKind::Poke => self.poke_name(task, mutation),
            MandatoryKind::Run(_) | MandatoryKind::HostRun(_) => {
                unreachable!("#run has a distinct facet")
            },
        };
        // An intercepted import has not committed. Keep its scope impact
        // until retry commits the supplied module or reports the miss.
        if matches!(
            report.outcome,
            Outcome::Ready(_) | Outcome::Failed(_) | Outcome::Error(_)
        ) {
            if mutation.root.kind == MandatoryKind::ContextContribution {
                self.finish_context_producer(id);
            }
            self.flush_bypasses(std::mem::take(&mut report.bypasses));
            opened.extend(self.finish_impact(id));
        }
        report
    }

    pub(super) fn poke_operands(&self, mutation: Mutation) -> Option<(SymId, SymId)> {
        use jai_ir::{ExprView, FragmentRoot, StmtView};
        let fragment = self.fragment(mutation.fragment, || {
            self.source(mutation.file)
                .outline_ir()
                .lower_mandatory(mutation.root)
        })?;
        let FragmentRoot::Statement(stmt) = fragment.root() else {
            return None;
        };
        let StmtView::Directive { directive } = fragment.stmt(stmt) else {
            return None;
        };
        let mut args = fragment.list(fragment.directive(directive).arguments);
        let mut ident = || match fragment.expr(args.next()?) {
            ExprView::Ident {
                symbol,
                backticks: 0,
            } => Some(symbol),
            _ => None,
        };
        let names = (ident()?, ident()?);
        args.next().is_none().then_some(names)
    }

    fn poke_name(&mut self, task: Task, mutation: Mutation) -> Report {
        let Some((module, name)) = self.poke_operands(mutation) else {
            return self.unsupported(task, "#poke_name requires a module and a name");
        };
        let mut bypasses = Vec::new();
        let mut resolve = |symbol, kind| {
            jai_check::lookup(
                self,
                LookupRequest {
                    site: LookupSite {
                        scope: self.files[mutation.file].scope,
                        syntax: ROOT_SYNTAX_CONTEXT,
                    },
                    backticks: 0,
                    symbol,
                    kind,
                    type_query: false,
                    span: task.span,
                    consumer: task.key,
                },
                &mut bypasses,
            )
        };
        let import = match resolve(module, LookupKind::Single) {
            Ok(LookupAnswer::Single(hit)) => hit.def,
            Err(jai_check::LookupError::Wait(wait)) => return self.wait(wait, task.span),
            _ => {
                return self.unsupported(
                    task,
                    format!("#poke_name target {module} is not a unique module"),
                );
            },
        };
        let target = match self.header(HeaderKey::Decl(import)) {
            Ok(Header::Module(module)) => self.modules[*module].private,
            Err(wait) => return self.wait(wait, task.span),
            _ => {
                return self
                    .unsupported(task, format!("#poke_name target {module} is not a module"));
            },
        };
        let defs: SmallVec<[DefId; 2]> = match resolve(name, LookupKind::OverloadSet) {
            Ok(LookupAnswer::Single(hit)) => smallvec::smallvec![hit.def],
            Ok(LookupAnswer::Overloads(hits)) => hits.into_iter().map(|hit| hit.def).collect(),
            Err(jai_check::LookupError::Wait(wait)) => return self.wait(wait, task.span),
            _ => {
                return self.unsupported(
                    task,
                    format!("#poke_name cannot resolve supplied name {name}"),
                );
            },
        };
        self.flush_bypasses(bypasses);
        for def in defs {
            if let Err(conflict) = self.scopes[target].poke(name, def) {
                return Outcome::error(diagnostic(
                    task.file,
                    task.span,
                    "SCOPE_MUTATION",
                    format!(
                        "poking {name} would change an earlier lookup at {:?}",
                        conflict.span
                    ),
                ))
                .into();
            }
            self.name_published(target, name);
        }
        Outcome::Ready(Value::Unit).into()
    }

    pub(super) fn local_import_layer(&mut self, layer: jai_check::LocalImportLayer) -> ScopeId {
        match layer {
            jai_check::LocalImportLayer::Child(parent) => {
                self.new_scope(Some(parent), ScopeKind::Block)
            },
            jai_check::LocalImportLayer::Extend(previous) => self.new_scope(
                self.scopes[previous].parent,
                ScopeKind::LocalImports(previous),
            ),
        }
    }

    pub(super) fn admit_local_namespace_using(
        &mut self,
        task: Task,
        request: jai_check::LocalNamespaceUsing,
        local: Option<jai_check::LocalAdmission>,
    ) -> Result<(), String> {
        if self.local_namespace_scopes.contains_key(&request) {
            return Ok(());
        }
        let Some(LocalView::Namespace(filter)) = local.and_then(|local| local.view) else {
            return Err("missing checked namespace filter".into());
        };
        let scope = self.local_import_layer(request.layer);
        // The checker has validated explicit selections. A fresh scope has no bypasses.
        let resolved = match request.target {
            jai_check::LocalNamespace::Module(target) => ResolvedUsing::Module {
                target,
                filter: *filter,
            },
            jai_check::LocalNamespace::Aggregate(target) => ResolvedUsing::Aggregate {
                target,
                filter: *filter,
            },
        };
        self.publish_using_edge(task, scope, resolved, &Map::default())?;
        self.local_namespace_scopes.insert(request, scope);
        Ok(())
    }

    pub(super) fn admit_local_import(
        &mut self,
        task: Task,
        request: LocalImport,
        local: Option<jai_check::LocalAdmission>,
    ) -> Result<(), String> {
        if self.local_imports.contains_key(&request) {
            return Ok(());
        }
        let site = request.site();
        let file = self.owner(site.fragment);
        let scope = match request {
            LocalImport::Bare { layer, .. } | LocalImport::Load { layer, .. } => {
                self.local_import_layer(layer)
            },
            LocalImport::Named(_) => self.files[file].scope,
        };
        let admitted = match request {
            LocalImport::Load {
                activation, layer, ..
            } => {
                // Forward projection and source traversal can have different
                // views. Issue a single set of files, globals and effects.
                let key = (site, activation);
                let mut mutations = Vec::new();
                let module = if let Some(&known) = self.local_load_sets.get(&key) {
                    known
                } else {
                    let Some(LocalView::Loads(loads)) = local.and_then(|local| local.view) else {
                        return Err("missing local file set".into());
                    };
                    // Neither locals nor file-private names cross a #load.
                    let issuer = self.load_issuer(file);
                    let parent = self.modules[self.files[issuer].module].private;
                    let exports = self.new_scope(Some(parent), ScopeKind::ModuleExport);
                    let module = self.module_with_exports(exports, ModuleOrigin::Local(issuer));
                    let private = self.modules[module].private;
                    mutations.reserve(loads.len());
                    for id in loads {
                        let site = jai_ir::DirectiveRef { id, ..site };
                        mutations.push(self.local_module_mutation(
                            LocalImport::Load {
                                site,
                                activation,
                                layer,
                            },
                            private,
                        )?);
                    }
                    self.local_load_sets.insert(key, module);
                    module
                };
                for target in [self.modules[module].private, self.modules[module].exports] {
                    self.publish_using_edge(
                        task,
                        scope,
                        ResolvedUsing::Scope {
                            target,
                            filter: jai_check::UsingFilter::All,
                        },
                        &Map::default(),
                    )?;
                }
                AdmittedLocalImport::Loads {
                    module,
                    scope,
                    mutations: mutations.into_boxed_slice(),
                }
            },
            LocalImport::Bare { .. } | LocalImport::Named(_) => {
                let mutation = self.local_module_mutation(request, scope)?;
                let actuals = if let Some(local) = local {
                    let parent = local.parent.ok_or("missing local argument scope")?;
                    let span = self.mutations[mutation].root.span;
                    Some(self.local_definition_scope(file, parent, span, local, None))
                } else {
                    None
                };
                AdmittedLocalImport::Import { mutation, actuals }
            },
        };
        self.local_imports.insert(request, admitted);
        Ok(())
    }

    fn local_module_mutation(
        &mut self,
        request: LocalImport,
        scope: ScopeId,
    ) -> Result<MutatorId, String> {
        let site = request.site();
        let file = self.owner(site.fragment);
        let directive = self
            .fragments
            .get(site.fragment.to_u32())
            .ok_or("missing local import fragment")?
            .directive(site.id);
        let token = directive.token.to_u32() as usize;
        let span = directive.span;
        let jai_ir::DirectivePayload::Module(module_site) = &directive.payload else {
            return Err("local import needs a parser-owned module request".into());
        };
        let root = MandatoryRoot {
            binding: jai_ir::RootBinding::Standalone,
            common: false,
            kind: match module_site.kind {
                jai_ir::ModuleDirectiveKind::Import => MandatoryKind::Import,
                jai_ir::ModuleDirectiveKind::Load => MandatoryKind::Load,
            },
            syntax: module_site.owner,
            token,
            span,
            visibility: jai_ir::ScopeVisibility::File,
            branch: None,
        };
        let id = self.mutations.push(Mutation {
            file,
            root,
            scope,
            fragment: site.fragment,
            assertion: None,
            declaration: None,
            local_import: Some(request),
        });
        if root.kind == MandatoryKind::Load {
            self.register_impact(id, file, root);
        }
        self.register(
            file,
            span,
            FacetKey::ScopeMutator(id),
            Lane::Coordinator,
            1,
            id.to_u32(),
        );
        Ok(id)
    }

    fn conditional(&mut self, task: Task, mutation: Mutation) -> Report {
        let Some(fragment) = self.fragment(mutation.fragment, || {
            self.source(mutation.file)
                .outline_ir()
                .lower_mandatory(mutation.root)
        }) else {
            return self.unsupported(task, "compile-time conditional could not be lowered");
        };
        let input = ConstExpressionInput {
            consumer: task.key,
            scope: self.files[mutation.file].scope,
            fragment_id: mutation.fragment,
            fragment,
            expected: ExpectedType::None,
        };
        let mut diagnostics = DiagSink::default();
        let mut bypasses = Vec::new();
        if matches!(fragment.root(), jai_ir::FragmentRoot::Statement(_)) {
            let checked = jai_check::check_file_cases(self, input, &mut diagnostics, &mut bypasses);
            let jai_check::CheckOutcome::Ready(cases) = checked else {
                return super::tasks::report(checked, &diagnostics, bypasses, |_| Value::Unit);
            };
            self.flush_bypasses(bypasses);
            let mut report: Report = Outcome::Ready(Value::Unit).into();
            report.demands = self.select_branches(
                mutation.file,
                mutation.root.syntax,
                |when| matches!(when, ConditionalBranch::Case(n) if cases.ordinals().contains(&n)),
            );
            return report;
        }
        let checked = check_const_expression(
            self,
            ConstExpressionInput {
                expected: ExpectedType::BooleanCondition,
                ..input
            },
            &mut diagnostics,
            &mut bypasses,
        );
        let mut report = super::tasks::report(checked, &diagnostics, bypasses, |constant| {
            Value::Const(constant.value, constant.ty)
        });
        if let Outcome::Ready(Value::Const(id, _)) = report.outcome {
            let ConstView::Bool(selected) = self.pool.const_view(id) else {
                return self.unsupported(task, "#if requires a Boolean constant");
            };
            self.flush_bypasses(std::mem::take(&mut report.bypasses));
            let branch = if selected {
                ConditionalBranch::Then
            } else {
                ConditionalBranch::Else
            };
            report.demands =
                self.select_branches(mutation.file, mutation.root.syntax, |when| when == branch);
        }
        report
    }

    #[cold]
    fn missing_module(&self, task: Task, name: &str, bare_file_import: bool) -> Diag {
        use jai_core::DiagNote;
        let mut diag = diagnostic(
            task.file,
            task.span,
            "MISSING_SOURCE",
            format!("module `{name}` not found"),
        );
        if let Some(suggestion) = self.similar_module(name) {
            let mut note = DiagNote::help(format!("did you mean `#import {suggestion:?}`?"));
            if bare_file_import {
                note.kind = jai_core::DiagNoteKind::CorrectBareImport { module: suggestion };
            }
            diag.notes.push(note);
        } else if name == "String_Builder"
            && self
                .module_resolutions
                .get("Basic")
                .is_some_and(|file| self.sources[file.0 as usize].stock_basic)
        {
            diag.notes.push(DiagNote::help(
                "use the type `String_Builder` from `Basic` instead of importing it as a module",
            ));
        } else if Path::new(name).is_relative() {
            if !self.module_dirs.is_empty() {
                let roots = self
                    .module_dirs
                    .iter()
                    .map(|dir| format!("`{}`", dir.display()))
                    .collect::<Vec<_>>()
                    .join(", ");
                diag.notes
                    .push(DiagNote::note(None, format!("searched in order: {roots}")));
            }
            let [directory, file, _] = module_candidates(Path::new("<parent>"), name);
            diag.notes.push(DiagNote::help(format!(
                "pass `-import_dir <parent>` for `{}` or `{}`",
                directory.display(),
                file.display()
            )));
        }
        diag
    }

    fn import_name(&self, unit: ScopeFileId, name: &str) -> Option<String> {
        let importer = self.source(unit).path.to_str();
        let mut selected = name;
        let mut seen = jai_base::HashSet::default();
        while let Some(next) = importer
            .and_then(|path| {
                self.import_remaps
                    .get(&(path.to_owned(), selected.to_owned()))
            })
            .or_else(|| {
                self.import_remaps
                    .get(&("*".to_owned(), selected.to_owned()))
            })
        {
            if !seen.insert(selected) {
                return None;
            }
            selected = next;
        }
        Some(selected.to_owned())
    }

    fn admit_inline_import(
        &mut self,
        unit: ScopeFileId,
        root: MandatoryRoot,
        bytes: std::sync::Arc<[u8]>,
        operand: TextRange,
    ) -> Result<FileId, crate::build::SessionError> {
        let parent = self.files[unit].file;
        let key = (parent, root.token);
        if let Some(&file) = self.inline_import_sources.get(&key) {
            return Ok(file);
        }
        // One source per authored (or materialized) directive, not per
        // activation or per equal text. Reentering it through an ordinary
        // load/import cycle selects the existing provider and instance key.
        let path = PathBuf::from(format!("<inline-import>/{}.jai", self.sources.len()));
        super::admission::check_source_size(&path, bytes.len())?;
        let directory = self
            .source_directory(parent, insertions::SourceSite::Directive(root.span.start))
            .map(Path::to_owned);
        let origin = jai_base::SourceOrigin {
            parent: jai_base::SourceOriginParent::External(std::sync::Arc::clone(
                self.source_capture(unit),
            )),
            call_site: operand,
            definition_site: None,
            label: "#import,string".into(),
        };
        let file = self.admit_generated_source(&path, bytes, Some(origin), directory);
        self.inline_import_sources.insert(key, file);
        Ok(file)
    }

    fn import_path(
        &self,
        unit: ScopeFileId,
        root: MandatoryRoot,
        name: &str,
        kind: ModulePathKind,
    ) -> Option<PathBuf> {
        let mut path = PathBuf::from(name);
        if path.is_relative() {
            path = self
                .source_directory(
                    self.files[unit].file,
                    insertions::SourceSite::Directive(root.span.start),
                )?
                .join(path);
        }
        if kind == ModulePathKind::Directory {
            path.push("module.jai");
        }
        Some(path)
    }

    fn module_directive(&mut self, task: Task, id: MutatorId, mutation: Mutation) -> Report {
        let importing = mutation.root.kind != MandatoryKind::Load;
        let mut demands = Vec::new();
        let named = mutation.root.binding != jai_ir::RootBinding::Standalone
            || matches!(mutation.local_import, Some(LocalImport::Named(_)));
        let site = match self.module_request(mutation) {
            Ok(site) => site,
            Err(reason) => return self.unsupported(task, reason),
        };
        let operand = match &site.operand {
            Ok(operand) => operand.as_ref(),
            Err(diag) => return Outcome::error((**diag).clone()).into(),
        };
        let qualifier = match operand {
            Some(ModuleDirectiveOperand::Path(path))
                if importing && !named && path.kind == ModulePathKind::Named =>
            {
                bare_import_qualifier(&path.value)
            },
            _ => None,
        };
        let target_unit = if let Some(&known) = self.import_files.get(&id) {
            known
        } else {
            let mut arguments = site.argument_groups.clone();
            if !importing && arguments.iter().any(|group| !group.arguments.is_empty()) {
                return self.unsupported(task, "#load does not accept module arguments");
            }
            let mut requested = None;
            let (name, file, path_kind) = match operand {
                Some(ModuleDirectiveOperand::Path(path)) => {
                    let name = path.value.clone();
                    let kind = path.kind;
                    let file = if let Some(&answer) = self.import_answers.get(&id) {
                        Ok(answer)
                    } else if !importing
                        && kind == ModulePathKind::File
                        && self.plugins.module == Some(task.file)
                        && name == "registry.jai"
                    {
                        self.load_plugin_registry(mutation.file, task.span, &mut requested)
                    } else {
                        match kind {
                            ModulePathKind::Named => {
                                let Some(selected) = self.import_name(mutation.file, &name) else {
                                    return self.unsupported(task, "cyclic import replacement");
                                };
                                let result = self.resolve_module(&selected);
                                if matches!(result, Ok(None)) {
                                    requested = Some(PathBuf::from(selected));
                                }
                                result
                            },
                            ModulePathKind::File | ModulePathKind::Directory => {
                                let Some(path) =
                                    self.import_path(mutation.file, mutation.root, &name, kind)
                                else {
                                    return self.unsupported(
                                        task,
                                        "a virtual source has no relative module directory",
                                    );
                                };
                                let result = self.acquire(&path);
                                if matches!(result, Ok(None)) {
                                    requested = Some(path);
                                }
                                result
                            },
                        }
                    };
                    (name, file, Some(kind))
                },
                Some(ModuleDirectiveOperand::Inline { bytes, range }) => {
                    let file = match self.admit_inline_import(
                        mutation.file,
                        mutation.root,
                        bytes.clone(),
                        *range,
                    ) {
                        Ok(file) => file,
                        Err(error) => {
                            return Outcome::error(diagnostic(
                                task.file,
                                task.span,
                                "SOURCE",
                                error.to_string(),
                            ))
                            .into();
                        },
                    };
                    // The public import name and argument diagnostics use a
                    // label, never the source text or an invented disk base.
                    (
                        self.sources[file.0 as usize]
                            .path
                            .to_string_lossy()
                            .into_owned(),
                        Ok(Some(file)),
                        None,
                    )
                },
                None => {
                    return Outcome::error(diagnostic(
                        task.file,
                        task.span,
                        "EXPECTED",
                        "expected a string literal for the module path".into(),
                    ))
                    .into();
                },
            };
            let file = match file {
                Ok(Some(file)) => file,
                Ok(None) => {
                    if importing
                        && !self.import_answers.contains_key(&id)
                        && let Some(SourceIntercept { events, .. }) = &mut self.intercept
                    {
                        events.push(crate::session::CompilerMessage::FailedImport {
                            name: SymId::intern(&name),
                            id,
                        });
                        return Outcome::ImportWait(id).into();
                    }
                    let diag = if path_kind == Some(ModulePathKind::Named) {
                        let requested =
                            requested.as_deref().and_then(Path::to_str).unwrap_or(&name);
                        let bare_file_import = mutation.root.kind == MandatoryKind::Import
                            && mutation.local_import.is_none()
                            && !named
                            && mutation.root.branch.is_none()
                            && arguments.iter().all(|group| group.arguments.is_empty())
                            && requested == name;
                        self.missing_module(task, requested, bare_file_import)
                    } else if importing {
                        let (directive, missing) = match path_kind {
                            Some(ModulePathKind::Directory) => {
                                ("#import,dir", "`module.jai` not found")
                            },
                            _ => ("#import,file", "file not found"),
                        };
                        // The operand belongs to the source excerpt; the resolved
                        // path can include a private directory from its origin.
                        let mut diag = diagnostic(
                            task.file,
                            task.span,
                            "MISSING_SOURCE",
                            format!("cannot resolve `{directive}` for `{name}`: {missing}"),
                        );
                        if Path::new(&name).is_relative() {
                            diag.notes.push(jai_core::DiagNote::note(
                                None,
                                format!("relative `{directive}` paths start in the directory of the source file"),
                            ));
                        }
                        diag
                    } else {
                        let path = requested.as_deref().unwrap_or_else(|| Path::new(&name));
                        let mut diag = diagnostic(
                            task.file,
                            task.span,
                            "MISSING_SOURCE",
                            format!("cannot load `{}`: file not found", path.display()),
                        );
                        if Path::new(&name).is_relative() {
                            diag.notes.push(jai_core::DiagNote::note(
                                None,
                                "relative `#load` paths start in the directory of the source file",
                            ));
                        }
                        diag
                    };
                    return Outcome::error(diag).into();
                },
                Err(error) => {
                    return Outcome::error(diagnostic(
                        task.file,
                        task.span,
                        "SOURCE",
                        error.to_string(),
                    ))
                    .into();
                },
            };
            let mut guarded = [None, None];
            let module = if importing {
                if let Err(wait) = self.prepare_parameters(file, None) {
                    return self.wait(wait, task.span);
                }
                self.classify_arguments(file, &mut arguments);
                // Register all settings before an instance actual can wait
                // on a reader. Each supplied setting is an independent root.
                let mut pending = None;
                let mut group = |kind| {
                    self.module_arguments(
                        task,
                        mutation,
                        (file, &name),
                        &arguments,
                        kind,
                        &mut pending,
                    )
                };
                let inputs = match group(Instance) {
                    Ok(inputs) => inputs,
                    Err(report) => return *report,
                };
                let program = match group(Program) {
                    Ok(inputs) => inputs,
                    Err(report) => return *report,
                };
                if let Some(report) = pending {
                    return report;
                }
                guarded = [inputs.guarded, program.guarded];
                let key = self.module_key(file, inputs.normalized);
                if let Some(&module) = self.module_paths.get(&key) {
                    module
                } else {
                    let module = self.new_module(false);
                    self.modules[module].import = Some((SymId::intern(&name), file));
                    self.modules[module].arguments = inputs.bindings;
                    if inputs.normalized.is_some() {
                        self.modules[module].origin = ModuleOrigin::Instance(key);
                    }
                    self.module_paths.insert(key, module);
                    module
                }
            } else {
                self.load_destination(mutation)
            };
            let before = self.files.len();
            let unit = self.admit_file(file, module);
            for overrides in guarded.into_iter().flatten() {
                self.check_parameter_overrides(unit, overrides, &mut demands);
            }
            if let Some(SourceIntercept { events, .. }) = &mut self.intercept {
                use jai_comptime_protocol::CompilerModuleType as Kind;

                use crate::session::CompilerMessage as Message;
                if importing {
                    let kind = if self.runtime == Some(module) {
                        Kind::RuntimeSupport
                    } else if self.modules[module].exports == PRELOAD {
                        Kind::Preload
                    } else {
                        Kind::File
                    };
                    events.push(Message::Import {
                        name: SymId::intern(&name),
                        unit,
                        file,
                        kind,
                    });
                }
                if self.files.len() != before {
                    events.push(Message::ScopedFile { file, unit });
                }
            }
            self.import_files.insert(id, unit);
            unit
        };
        let index = FacetKey::FileIndex(target_unit);
        if !matches!(self.facets.get(index), Some(FacetSlot::Ready(_))) {
            let mut report = self.wait(index.into(), task.span);
            report.demands = demands;
            return report;
        }
        if !importing {
            return Outcome::Ready(Value::Unit).into();
        }
        let module = self.files[target_unit].module;
        let module_key = FacetKey::ModuleInstance(module);
        if !self.facets.is_registered(module_key) {
            self.register(
                target_unit,
                TextRange::new(0, 0),
                module_key,
                Lane::Coordinator,
                1,
                module.to_u32(),
            );
        }
        // Host import actuals use their own lexical file, but the committed
        // edge and qualifier belong to all host runs in this module instance.
        let destination = match self.scopes[mutation.scope].kind {
            ScopeKind::HostRun(imports) => imports,
            _ => mutation.scope,
        };
        let mut report: Report = if named {
            Outcome::Ready(Value::Unit).into()
        } else {
            self.add_import_edge(task, destination, module)
        };
        report.demands.extend(demands);
        report.demands.push(module_key);
        if !matches!(report.outcome, Outcome::Ready(_)) {
            return report;
        }
        if named || mutation.local_import.is_some() {
            self.import_results.insert(id, module);
        }
        if let Some(name) = qualifier {
            // The caller's authored request outlives the FileIndex wait;
            // install both namespace paths only after the import commits.
            self.scopes[destination].add_bare_import(name, module);
        }
        report
    }

    pub(super) fn module_key(&self, file: FileId, args: Option<PolyArgsId>) -> ModuleKeyId {
        self.pool.intern_module_key(ModuleKey { entry: file, args })
    }

    /// Reuse import resolution and slot matching without acquiring source or
    /// evaluating arguments. The real request owns any matching diagnostics.
    pub(super) fn known_program_offers(
        &self,
        unit: ScopeFileId,
        root: MandatoryRoot,
        offers: &mut crate::scheduler::PossibleOffers,
    ) -> bool {
        let Some(site) = self.source(unit).module_site(root.token) else {
            return false;
        };
        let (file, name) = match &site.operand {
            Ok(Some(ModuleDirectiveOperand::Inline { .. })) => {
                let key = (self.files[unit].file, root.token);
                let Some(&file) = self.inline_import_sources.get(&key) else {
                    return false;
                };
                let name = self.sources[file.0 as usize]
                    .path
                    .to_str()
                    .expect("inline source label");
                (Some(file), name)
            },
            Ok(Some(ModuleDirectiveOperand::Path(path))) => {
                let name = path.value.as_str();
                let file = match path.kind {
                    ModulePathKind::Named => self
                        .import_name(unit, name)
                        .and_then(|resolved| self.module_resolutions.get(&resolved).copied()),
                    ModulePathKind::File | ModulePathKind::Directory => self
                        .import_path(unit, root, name, path.kind)
                        .and_then(|path| self.entry_file(&path)),
                };
                (file, name)
            },
            Ok(None) | Err(_) => return false,
        };
        let Some(file) = file else {
            return false;
        };
        let mut groups = site.argument_groups.clone();
        self.classify_arguments(file, &mut groups);
        if groups
            .iter()
            .any(|g| g.kind == Program && !g.arguments.is_empty())
            && let Ok(matched) =
                self.argument_slots(self.files[unit].file, file, name, &groups, Program)
        {
            for ((formal, _), actual) in matched.parameters.into_iter().zip(matched.slots) {
                if actual.is_some() {
                    offers.settings.push((file, formal.name));
                }
            }
        }
        // A known file is not necessarily a known instance. An unevaluated
        // instance argument can select fresh source admissions, even if the
        // import has no direct program actuals. Keep any direct offers above.
        !groups
            .iter()
            .any(|g| g.kind == Instance && !g.arguments.is_empty())
            && self.module_paths.contains_key(&self.module_key(file, None))
    }

    fn classify_arguments(&self, file: FileId, arguments: &mut [jai_ir::ModuleArgumentGroup]) {
        // A sole named list can select program parameters when the provider
        // declares no instance parameters (e.g. GetRect's type provider).
        // Keep positional arguments and explicitly split lists unambiguous.
        if let [group] = arguments
            && group.kind == Instance
            && !group.arguments.is_empty()
            && group.arguments.iter().all(|arg| arg.name.is_some())
        {
            let declarations = || {
                self.sources[file.0 as usize]
                    .outline_ir()
                    .module_parameters()
                    .flat_map(|site| &site.groups)
            };
            if declarations().any(|g| g.kind == Program)
                && declarations().all(|g| g.kind != Instance || g.parameters.is_empty())
            {
                group.kind = Program;
            }
        }
    }

    fn argument_slots<'a>(
        &self,
        file: FileId,
        target: FileId,
        module: &str,
        groups: &'a [jai_ir::ModuleArgumentGroup],
        kind: jai_ir::ModuleParameterGroup,
    ) -> Result<ArgumentSlots<'a>, Box<Diag>> {
        // Match slots before checking any expression. Named arguments can be
        // written in reverse order, but a formal type sees earlier selections.
        let mut guarded = false;
        let mut parameters = Vec::new();
        for site in self.sources[target.0 as usize]
            .outline_ir()
            .module_parameters()
        {
            for group in site.groups.iter().filter(|group| group.kind == kind) {
                if site.branch.is_some() && !group.parameters.is_empty() {
                    guarded = true;
                }
                parameters.extend(group.parameters.iter().map(|&param| (param, site.branch)));
            }
        }
        // A guarded alternative must not hide an unconditional annotation.
        // Use the same representative slot for named and positional imports;
        // selection still has to confirm its name and position below.
        let mut named = Map::default();
        for (index, (param, branch)) in parameters.iter().enumerate() {
            if branch.is_none() {
                named.insert(param.name, index);
            } else {
                named.entry(param.name).or_insert(index);
            }
        }
        let mut slots = vec![None; parameters.len()];
        let mut next = 0;
        enum AssociationError<'a> {
            Unknown(&'a jai_ir::ModuleArgument, SymId),
            TooMany(&'a jai_ir::ModuleArgument),
            Duplicate(&'a jai_ir::ModuleArgument, SymId),
        }
        let invalid = |argument: &jai_ir::ModuleArgument, message| {
            let mut span = argument.range;
            if let Some(name) = argument.name {
                span.end = span
                    .end
                    .min(span.start.saturating_add(name.as_str().len() as u32));
            }
            diagnostic(file, span, "MODULE_ARGUMENT", message)
        };
        let mut arguments = groups
            .iter()
            .filter(|group| group.kind == kind)
            .flat_map(|group| &group.arguments);
        let mut associate = |argument: &'a jai_ir::ModuleArgument| {
            let slot = if let Some(name) = argument.name {
                let Some(&slot) = named.get(&name) else {
                    return Err(AssociationError::Unknown(argument, name));
                };
                slot
            } else {
                while let Some((param, _)) = parameters.get(next) {
                    if slots[named[&param.name]].is_none() {
                        break;
                    }
                    next += 1;
                }
                parameters
                    .get(next)
                    .map_or(next, |(param, _)| named[&param.name])
            };
            let Some(result) = slots.get_mut(slot) else {
                return Err(AssociationError::TooMany(argument));
            };
            if result.is_some() {
                return Err(AssociationError::Duplicate(
                    argument,
                    parameters[slot].0.name,
                ));
            }
            *result = Some(argument);
            Ok(())
        };
        match arguments.try_for_each(&mut associate) {
            Ok(()) => {},
            Err(AssociationError::TooMany(arg)) => {
                let count = groups
                    .iter()
                    .filter(|group| group.kind == kind)
                    .map(|group| group.arguments.len())
                    .sum::<usize>();
                let limit = named.len();
                let plural = if limit == 1 { "" } else { "s" };
                return Err(Box::new(invalid(
                    arg,
                    format!(
                        "module `{module}` accepts at most {limit} argument{plural} in this group, got {count}"
                    ),
                )));
            },
            Err(AssociationError::Duplicate(arg, name)) => {
                return Err(Box::new(invalid(
                    arg,
                    format!("`{name}` was supplied twice for module `{module}`"),
                )));
            },
            Err(AssociationError::Unknown(argument, name)) => {
                let mut diag = invalid(
                    argument,
                    format!("unknown parameter `{name}` for module `{module}`"),
                );
                // Finish association, not evaluation. The import needs a
                // single edit that leaves all supplied slots unambiguous.
                if arguments.try_for_each(&mut associate).is_err() {
                    return Err(Box::new(diag));
                }
                if guarded {
                    // A guard may remove or duplicate a name and shift every
                    // following position. Don't evaluate it just to give help.
                    for (param, branch) in &parameters {
                        if branch.is_some() {
                            named.remove(&param.name);
                        }
                    }
                    if slots
                        .iter()
                        .flatten()
                        .any(|arg| arg.name.is_none_or(|n| !named.contains_key(&n)))
                    {
                        return Err(Box::new(diag));
                    }
                }
                let vacant = named
                    .into_iter()
                    .filter_map(|(name, index)| slots[index].is_none().then_some(name.as_str()));
                if let Some(best) = jai_core::spelling::closest(name.as_str(), vacant) {
                    diag.notes
                        .push(jai_core::DiagNote::help(format!("did you mean `{best}`?")));
                }
                return Err(Box::new(diag));
            },
        }
        Ok(ArgumentSlots {
            parameters,
            slots,
            guarded,
        })
    }

    fn module_arguments(
        &mut self,
        task: Task,
        mutation: Mutation,
        (target, module): (FileId, &str),
        groups: &[jai_ir::ModuleArgumentGroup],
        kind: jai_ir::ModuleParameterGroup,
        pending: &mut Option<Report>,
    ) -> Result<ModuleInputs, Box<Report>> {
        if !groups
            .iter()
            .any(|g| g.kind == kind && !g.arguments.is_empty())
        {
            return Ok(ModuleInputs::default());
        }
        // A file import reads actuals in its lexical file, not the scope
        // receiving the view. Host and local imports have their own scopes.
        let scope = match (mutation.root.kind, mutation.local_import) {
            (_, Some(request)) => match self.local_imports[&request] {
                AdmittedLocalImport::Import {
                    actuals: Some(scope),
                    ..
                } => scope,
                _ => {
                    return Err(Box::new(
                        self.unsupported(task, "missing local argument scope"),
                    ));
                },
            },
            (MandatoryKind::Import, None) => self.files[mutation.file].scope,
            _ => mutation.scope,
        };
        let ArgumentSlots {
            parameters,
            slots,
            guarded,
        } = self
            .argument_slots(task.file, target, module, groups, kind)
            .map_err(|diag| Box::new(Report::from(Outcome::error(*diag))))?;
        let mut guarded = guarded.then(|| parameters::Overrides::new(task.file, kind));
        let through = parameters
            .iter()
            .zip(&slots)
            .rposition(|((param, _), arg)| {
                arg.is_some()
                    && matches!(
                        param.header,
                        Some(jai_ir::ModuleParameterHeader::Dependent(_))
                    )
            })
            .unwrap_or(0);
        let mut prefix = self
            .parameter_scopes
            .get(&target)
            .map(|p| self.files[p.unit].scope);
        let mut defaults = SmallVec::<[_; 4]>::new();

        let mut normalized = SmallVec::<[PolyArg; 8]>::new();
        let mut bindings = Map::default();
        for (index, ((param, branch), argument)) in parameters.into_iter().zip(slots).enumerate() {
            let mut value = None;
            if let Some(argument) = argument {
                let header = prefix.map_or(parameters::FormalType::Inferred, |scope| {
                    self.module_header(target, scope, param)
                });
                let (def, fresh) = self.module_actual(
                    task,
                    (mutation.file, scope),
                    param,
                    argument,
                    header,
                    (kind == Program).then_some(target),
                );
                let conditional = kind == Program && branch.is_some();
                if let Some(overrides) = &mut guarded {
                    overrides.record(param.name, argument, conditional.then_some(def));
                }
                if kind == Program {
                    if !conditional {
                        if fresh {
                            self.offer_program_argument(target, def);
                        }
                        let key = FacetKey::Value(def);
                        if !matches!(self.facets.get(key), Some(FacetSlot::Ready(_))) {
                            pending
                                .get_or_insert_with(|| self.wait(key.into(), argument.range))
                                .demands
                                .push(key);
                        }
                    }
                } else {
                    let key = FacetKey::Value(def);
                    let Some(&FacetSlot::Ready(Value::Const(id, ty))) = self.facets.get(key) else {
                        pending
                            .get_or_insert_with(|| self.wait(key.into(), argument.range))
                            .demands
                            .push(key);
                        // A later type might depend on this instance value.
                        return Ok(ModuleInputs::default());
                    };
                    normalized.push(PolyArg::Const(
                        self.pool.intern_const(ConstView::U64(index as u64)),
                    ));
                    normalized.push(PolyArg::Type(ty));
                    normalized.push(PolyArg::Const(id));
                    bindings.insert(param.name, (id, ty));
                    value = Some((id, ty));
                }
            }
            // The import cannot rely on a declaration whose guard requires
            // that very instance. In particular do not run a dead default.
            if index < through && branch.is_none() {
                let (scope, def) = self.extend_parameter_prefix(
                    target,
                    prefix.expect("dependent formal has provider"),
                    kind,
                    param,
                    value,
                );
                prefix = Some(scope);
                // Program prefixes always read the shared setting. Never
                // turn a demanded default into an explicit request.
                if kind == Instance && value.is_none() {
                    defaults.push((param.name, def));
                }
            }
        }
        // A default needed for a later type has already produced its value.
        // Carry it into the instance without turning omission into an explicit
        // slot of its identity or forcing unrelated defaults.
        for (name, def) in defaults {
            if let Some(FacetSlot::Ready(Value::Const(id, ty))) =
                self.facets.get(FacetKey::Value(def))
            {
                bindings.insert(name, (*id, *ty));
            }
        }
        Ok(ModuleInputs {
            guarded,
            normalized: (kind == Instance).then(|| self.pool.intern_poly_args(&normalized)),
            bindings,
        })
    }

    pub(super) fn publish_using_edge(
        &mut self,
        task: Task,
        owner: ScopeId,
        resolved: ResolvedUsing,
        exposures: &Map<SymId, SmallVec<[DefId; 2]>>,
    ) -> Result<(), String> {
        let id =
            UsingEdgeId::from_u32(u32::try_from(self.usings.len()).expect("using edge overflow"));
        self.scopes[owner]
            .add_using(id, |name| exposures.get(&name).cloned().unwrap_or_default())
            .map_err(|bypass| {
                format!("using would change an earlier lookup of {}", bypass.symbol)
            })?;
        let edge = UsingEdge {
            id,
            owner,
            span: task.span,
            is_as: false,
            static_only: None,
        };
        // ResolvedUsing already owns the exact filter. Keep one copy there;
        // no duplicate set is needed in the early filter for a resolved edge.
        self.usings.push(ImportEdge { edge, resolved });
        // A new namespace view can expose names without declaring them.
        // Recheck just unresolved readers, not every name in the provider.
        self.opened_names
            .extend(self.intercept_names.drain().map(WaitTarget::InterceptName));
        Ok(())
    }

    fn program_export(&mut self, task: Task, mutation: Mutation) -> Report {
        use jai_ir::{DirectiveKind, FragmentRoot, StmtView};
        let Some(def) = mutation.declaration else {
            return self.unsupported(task, "startup/export directive must decorate a declaration");
        };
        let Some(fragment) = self.fragment(mutation.fragment, || {
            self.source(mutation.file)
                .outline_ir()
                .lower_mandatory(mutation.root)
        }) else {
            return self.unsupported(task, "startup/export directive could not be lowered");
        };
        let FragmentRoot::Statement(stmt) = fragment.root() else {
            return self.unsupported(task, "invalid export root");
        };
        let StmtView::Directive { directive } = fragment.stmt(stmt) else {
            return self.unsupported(task, "invalid export directive");
        };
        let directive = fragment.directive(directive);
        let decl = self.defs[def];
        let procedure = if let Some(proc) = decl.proc {
            match self.header(HeaderKey::Decl(def)) {
                Ok(Header::Procedure(header)) => Some((proc, header.signature)),
                Ok(_) => return self.unsupported(task, "startup/export target is not a procedure"),
                Err(wait) => return self.wait(wait, task.span),
            }
        } else {
            None
        };
        let mut ready: Report = Outcome::Ready(Value::Unit).into();
        if let Some((proc, _)) = procedure {
            ready.demands.push(self.proc_facet(proc));
        }
        match directive.kind {
            DirectiveKind::EntryPoint => {
                let Some((proc, _)) = procedure else {
                    return self.unsupported(task, "#entry_point requires a procedure");
                };
                if self.explicit_entry.is_some_and(|entry| entry != proc) {
                    return self.unsupported(task, "more than one explicit entry point");
                }
                self.explicit_entry = Some(proc);
            },
            DirectiveKind::ProgramExport => {
                let symbol = match export_symbol(fragment, directive, decl.name) {
                    Ok(symbol) => symbol,
                    Err(message) => return self.unsupported(task, message),
                };
                // Procedure aliases use the native symbol spelling; data aliases
                // pass directly to LLVM, including its no-mangle escape.
                let reserved = if procedure.is_some() {
                    self.target
                        .reserves_context_symbol(&jai_jir::native_symbol(&symbol))
                } else {
                    let name = symbol.strip_prefix('\x01').map_or(symbol.as_str(), |raw| {
                        if self.target.os() == jai_semantic_model::TargetOs::Macos {
                            raw.strip_prefix('_').unwrap_or(raw)
                        } else {
                            raw
                        }
                    });
                    self.target.reserves_context_symbol(name)
                };
                if reserved {
                    return self.unsupported(
                        task,
                        format!("native export `{symbol}` is reserved for Context startup"),
                    );
                }
                let target = if let Some((proc, signature)) = procedure {
                    if symbol == "main" {
                        if !self
                            .pool
                            .proc_sig(signature)
                            .flags
                            .contains(jai_intern::ProcFlags::C_CALL)
                        {
                            return self.unsupported(task, "authored C main must use #c_call");
                        }
                        if self.runtime == Some(self.files[mutation.file].module) {
                            if self.runtime_entry.replace(proc).is_some() {
                                return self.unsupported(
                                    task,
                                    "more than one Runtime_Support startup provider",
                                );
                            }
                            return ready;
                        }
                    }
                    ExportTarget::Procedure(proc)
                } else if decl.kind == DeclKind::Global {
                    if symbol == "main" {
                        return self
                            .unsupported(task, "authored C main must be a #c_call procedure");
                    }
                    if jai_semantic_model::CheckHook::from_symbol(&symbol).is_some() {
                        return self.unsupported(
                            task,
                            format!("runtime check hook `{symbol}` must be a procedure"),
                        );
                    }
                    // A lazy module need not have checked this initializer yet.
                    let Some(global) = self.global(def) else {
                        return self.wait(FacetKey::Value(def).into(), task.span);
                    };
                    if matches!(
                        global.initializer,
                        jai_lower_jir::GlobalInitializer::External { .. }
                    ) {
                        return self
                            .unsupported(task, "#program_export cannot define #elsewhere storage");
                    }
                    ExportTarget::Global(def)
                } else {
                    return self.unsupported(
                        task,
                        "#program_export requires a procedure or mutable global",
                    );
                };
                match self.exports.entry(symbol) {
                    hashbrown::hash_map::Entry::Vacant(slot) => {
                        slot.insert(target);
                    },
                    hashbrown::hash_map::Entry::Occupied(slot) => {
                        let message = format!("duplicate native export {:?}", slot.key());
                        return self.unsupported(task, message);
                    },
                }
            },
            _ => return self.unsupported(task, "unrecognized startup/export directive"),
        }
        ready
    }
}

fn export_symbol(
    fragment: &Fragment,
    directive: &jai_ir::DirectiveUse,
    name: SymId,
) -> Result<String, &'static str> {
    use jai_ir::{DecodedLiteral, ExprView, LiteralKind};
    let mut operands = fragment.list(directive.arguments);
    let Some(arg) = operands.next() else {
        return Ok(name.as_str().to_owned());
    };
    let ExprView::Literal {
        token,
        kind: LiteralKind::String,
    } = fragment.expr(arg)
    else {
        return Err("#program_export expects an optional literal symbol");
    };
    if operands.next().is_some() {
        return Err("#program_export expects an optional literal symbol");
    }
    let Ok(DecodedLiteral::Bytes(bytes)) = fragment.decode_literal(token, LiteralKind::String)
    else {
        return Err("#program_export requires a literal symbol");
    };
    if bytes.is_empty() || bytes.contains(&0) {
        return Err("invalid empty or NUL-containing #program_export symbol");
    }
    String::from_utf8(bytes).map_err(|_| "native export symbol must be UTF-8")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::{Runner, SessionStep};

    fn setup(source: &str) -> (Runner<Workspace>, Comptime) {
        let config = SessionConfig {
            module_dirs: vec![Path::new(env!("CARGO_MANIFEST_DIR")).join("../../modules")],
            ..Default::default()
        };
        let path = Path::new("/runs.jai");
        let mut workspace = Workspace::new(path, &config, &config.initial_build_options()).unwrap();
        let mut roots = workspace.bootstrap(None).unwrap();
        roots.push(workspace.add_named_program_source(path, source).unwrap().1);
        (
            Runner::new(workspace, roots, 1, false, false, None),
            Comptime::new(&config),
        )
    }

    #[test]
    fn common_code_keeps_its_own_load_in_events_and_call_headers() {
        use jai_vm::machine::CheckedModule;

        jai_base::run_on_compiler_stack(|| {
            let (mut runner, mut ctfe) =
                setup(r#"M :: #import "Shared"; #assert #run M.selected() == 1;"#);
            let world = runner.workspace_mut();
            let source = r#"
                #module_parameters(N := 1) {
                    shared :: () -> s64 { return 0; }
                }
                selected :: () -> s64 { return shared() + N; }
            "#;
            let file = world.admit_generated_source(
                Path::new("/Shared.jai"),
                source.as_bytes().into(),
                None,
                None,
            );
            world.module_resolutions.insert("Shared".into(), file);
            world.begin_intercept(jai_comptime_protocol::CompilerInterceptFlags::empty());
            while runner.step_until_quiescent_or_yield(&mut ctfe) == SessionStep::Yielded {}
            let (mut world, schedule) = runner.into_parts();
            assert!(
                schedule.diagnostics.is_empty(),
                "{:?}",
                schedule.diagnostics
            );
            assert!(world.diagnostics().is_empty(), "{:?}", world.diagnostics());
            let mut common = None;
            let mut linked = None;
            for event in world.take_intercept_events().unwrap() {
                let crate::CompilerMessage::Typechecked {
                    payload,
                    facet,
                    declaration,
                } = event
                else {
                    continue;
                };
                let name = world.defs[declaration].name.as_str();
                if !matches!(name, "shared" | "selected") || payload.procedure_bodies.is_empty() {
                    continue;
                }
                let part = world
                    .issue_guest_code(facet, declaration, *payload, 1, false, &Map::default())
                    .unwrap()
                    .unwrap();
                let load = part.view.load.as_ref().unwrap();
                assert_eq!(load.file, file);
                assert!(load.from_a_string);
                if name == "shared" {
                    assert!(matches!(load.module, CheckedModule::Common));
                    common = Some(load.unit);
                } else {
                    assert!(matches!(load.module, CheckedModule::Imported {
                        name: "Shared"
                    }));
                    let (_, provider) = part.view.providers.values().next().unwrap();
                    assert!(matches!(provider.module, CheckedModule::Common));
                    assert_ne!(load.unit, provider.unit);
                    linked = Some(provider.unit);
                }
            }
            assert!(common.is_some());
            assert_eq!(common, linked);
        });
    }

    #[test]
    fn unanswered_import_keeps_scope_open_until_retry() {
        use crate::session::CompilerMessage;
        jai_base::run_on_compiler_stack(|| {
            let (mut runner, mut ctfe) = setup(r#"#import "AbsentImportFixture";"#);
            runner
                .workspace_mut()
                .begin_intercept(jai_comptime_protocol::CompilerInterceptFlags::empty());
            while runner.step_until_quiescent_or_yield(&mut ctfe) == SessionStep::Yielded {}
            assert_eq!(
                runner.step_until_quiescent_or_yield(&mut ctfe),
                SessionStep::HostWait
            );
            assert!(runner.take_vm_wait().is_none());
            let world = runner.workspace();
            let Some(CompilerMessage::FailedImport { id, .. }) =
                world.intercept.as_ref().unwrap().events.last()
            else {
                panic!("expected a missing import")
            };
            let id = *id;
            let pending = |world: &Workspace| {
                world
                    .scopes
                    .iter()
                    .any(|scope| scope.active_mutators().contains(&id))
            };
            assert!(pending(world));
            runner.expire_import();
            runner.issue_import(id, 1);
            const FULL_TEXT: u8 = 3;
            assert!(
                runner
                    .provide_import(1, FULL_TEXT, Vec::new(), None)
                    .is_err()
            );
            while runner.step_until_quiescent_or_yield(&mut ctfe) == SessionStep::Yielded {}
            let (world, schedule) = runner.into_parts();
            assert!(!pending(&world));
            assert!(
                matches!(schedule.diagnostics.as_slice(), [diag] if diag.code == "MISSING_SOURCE")
            );
        });
    }

    fn check(source: &str) -> Workspace {
        let (mut runner, mut ctfe) = setup(source);
        while runner.step_until_quiescent_or_yield(&mut ctfe) == SessionStep::Yielded {}
        let (world, schedule) = runner.into_parts();
        assert!(
            schedule.diagnostics.is_empty(),
            "{:?}",
            schedule.diagnostics
        );
        assert!(world.diagnostics().is_empty(), "{:?}", world.diagnostics());
        world
    }

    #[test]
    fn inline_modify_and_inherited_abi_share_parameter_scope() {
        jai_base::run_on_compiler_stack(|| {
            let mut world = check(
                r#"
Callback :: #type (s32) -> s32;
Slot :: struct(F: Callback) { value: s32; }
Target :: #type (*Slot(null), s32) -> s32 #no_context;

probe :: () -> s32 {
    selected: Target = ($cb: (value: s32 = 1) -> s32, slot: *Slot(cb), evidence: $T) -> s32
    #modify { return true; }
    { return 7; };
    return selected(null, 0);
}
#assert #run probe() == 7;
"#,
            );
            let mut hooks = world
                .modify_hooks
                .iter()
                .filter(|(key, _)| world.is_program_file(world.defs[key.decl].file));
            let (&modify, _) = hooks.next().expect("literal reached #modify");
            assert!(hooks.next().is_none());
            let input = PolyArg::Const(ConstId::NULL);
            let ty = PolyArg::Type(TypeId::S32);
            assert_eq!(world.pool.modify_inputs(modify.inputs), &[
                Some(input),
                Some(ty)
            ]);
            let &modify::Decision::Accepted(args) = world.modify_decision(modify).unwrap() else {
                panic!("literal's #modify rejected its arguments");
            };
            assert_eq!(world.pool.poly_args(args), &[input, ty]);

            let def = modify.decl;
            let Ok(Header::Procedure(template)) = world.header(HeaderKey::Decl(def)) else {
                panic!("literal has no checked template header");
            };
            assert!(world.pool.proc_sig(template.signature).has_context());
            let authored_key = ProcInstanceKey {
                decl: def,
                args,
                signature: template.signature,
            };
            assert!(world.specialization_instance(authored_key).is_none());
            let instantiation::ProcedureRow::Selected(ids) = &world.specializations[&(def, args)]
            else {
                panic!("the inherited ABI was not selected");
            };
            let &[instance] = ids.as_slice() else {
                panic!("only the requested ABI may consume an instance ID");
            };
            let proc = world.instances[instance].proc;
            let Ok(Header::Procedure(header)) = world.header(HeaderKey::Instance(instance)) else {
                panic!("selected instance has no checked header");
            };
            assert_eq!(header.proc, Some(proc));
            assert!(
                world
                    .pool
                    .proc_sig(header.signature)
                    .flags
                    .contains(jai_intern::ProcFlags::NO_CONTEXT)
            );

            let file = world.defs[def].file;
            let hook_scope = world.procedure_scope(ProcOrigin::Modify(modify), file);
            assert_eq!(
                hook_scope,
                world.procedure_scope(world.procs[proc].origin, file),
                "the selected ABI must use the same parameter scope as #modify for this row"
            );

            // Admit the same inline callback with an open Type slot. It must
            // have a hook-only scope, not take or replace the complete row.
            let incomplete = jai_check::ModifyKey {
                decl: def,
                inputs: world.pool.intern_modify_inputs(&[Some(input), None]),
            };
            let rows = world.specializations.len();
            let instances = world.instances.len();
            world
                .admit_modify(
                    incomplete,
                    &mut instantiation::Caller::new(
                        FacetKey::Header(HeaderKey::Decl(def)),
                        (world.files[file].file, world.defs[def].span),
                        WaitTarget::ModifyHook(incomplete),
                    ),
                )
                .expect("inline hook with an open slot");
            let open_scope = world.procedure_scope(ProcOrigin::Modify(incomplete), file);
            assert_ne!(open_scope, hook_scope);
            assert_eq!(
                world.polymorphic_binding(open_scope, SymId::intern("cb")),
                Some(input)
            );
            assert_eq!(
                world.polymorphic_binding(open_scope, SymId::intern("T")),
                None
            );
            assert_eq!(world.specializations.len(), rows);
            assert_eq!(world.instances.len(), instances);
        });
    }

    #[test]
    fn inline_import_owns_one_source_across_argument_waits_and_keeps_occurrences_distinct() {
        jai_base::run_on_compiler_stack(|| {
            let world = check(
                r##"
                A :: #import,string "#module_parameters(N: s64 = 0); value :: N;"(N = ANSWER);
                B :: #import,string "#module_parameters(N: s64 = 0); value :: N;"(N = 9);
                ANSWER :: #run supply();
                supply :: () -> s64 { return 42; }
                #assert A.value == 42;
                #assert B.value == 9;
            "##,
            );
            let mut selected = world.inline_import_sources.values().copied();
            let first = selected.next().unwrap();
            let second = selected.next().unwrap();
            assert_ne!(first, second);
            assert!(selected.next().is_none());
            // Counting admitted sources, not cache entries, also catches a
            // second admission that overwrites the original key on replay.
            assert_eq!(
                world
                    .sources
                    .iter()
                    .filter(|source| { source.path.starts_with("<inline-import>") })
                    .count(),
                2
            );
        });
    }

    #[test]
    fn loading_the_inline_import_owner_again_reuses_the_original_source() {
        jai_base::run_on_compiler_stack(|| {
            let (mut runner, mut ctfe) = setup(
                r#"
                Outer :: #import "Owner";
                #assert Outer.Capsule.marker == 42;
            "#,
            );
            let path = std::env::temp_dir().join("inline-import-owner.jai");
            let world = runner.workspace_mut();
            let owner = world.admit_generated_source(
                &path,
                r##"Capsule :: #import,string "#load \"inline-import-owner.jai\"; marker :: 42;";"##.as_bytes().into(),
                None,
                path.parent().map(Path::to_owned),
            );
            world.module_resolutions.insert("Owner".into(), owner);
            world.paths.insert(path, owner);
            while runner.step_until_quiescent_or_yield(&mut ctfe) == SessionStep::Yielded {}
            let (world, schedule) = runner.into_parts();
            assert!(
                schedule.diagnostics.is_empty(),
                "{:?}",
                schedule.diagnostics
            );
            assert!(world.diagnostics().is_empty(), "{:?}", world.diagnostics());
            assert_eq!(world.inline_import_sources.len(), 1);
            let file = *world.inline_import_sources.values().next().unwrap();
            let mut imports = world
                .import_files
                .values()
                .copied()
                .filter(|&unit| world.files[unit].file == file);
            let first = imports.next().unwrap();
            assert_eq!(imports.next(), Some(first));
            assert!(imports.next().is_none());
        });
    }

    #[test]
    fn inline_import_from_baseless_source_does_not_invent_a_directory() {
        jai_base::run_on_compiler_stack(|| {
            let (mut runner, mut ctfe) = setup("");
            let (_, root) = runner
                .workspace_mut()
                .add_build_string(
                    br##"#import,string "#load \"neighbor.jai\";";"##.to_vec(),
                    None,
                    BuildStringTarget::Program { directory: None },
                )
                .unwrap();
            assert!(runner.demand_new(root));
            while runner.step_until_quiescent_or_yield(&mut ctfe) == SessionStep::Yielded {}
            let (world, schedule) = runner.into_parts();
            assert!(
                matches!(schedule.diagnostics.as_slice(), [diag]
                if diag.message == "a virtual source has no relative module directory"),
                "{:?}",
                schedule.diagnostics
            );
            let child = *world.inline_import_sources.values().next().unwrap();
            assert!(world.sources[child.0 as usize].directory().is_none());
        });
    }

    #[test]
    fn cold_method_chains_share_one_lowering_retry() {
        jai_base::run_on_compiler_stack(|| {
            let preparations = |root: &str| {
                check(&format!(r#"
                M :: #import,string "Leaf :: struct {{ inspect :: (p: *u8) {{}} }}
                    Pair :: struct {{ inspect :: (p: *Leaf) {{}} }}
                    Chain :: struct {{ inspect :: (p: *Pair) {{}} }}";
                probe :: () -> s64 #no_context {{ i := type_info(M.{root}); return i.members.count; }}
                #assert #run probe() == 1;
            "#)).ctfe_preparations
            };
            assert!(preparations("Chain") <= preparations("Leaf"));
        });
    }

    #[test]
    fn descriptor_sources_share_a_wave_without_selecting_storage_only_instances() {
        jai_base::run_on_compiler_stack(|| {
            let preparations = |members: &str| {
                let world = check(&format!(
                    r#"
                    A :: struct(T: Type) {{ x:T; }}
                    B :: struct(T: Type) {{ x:T; }}
                    C :: struct(T: Type) {{ x:T; }}
                    D :: struct(T: Type) {{ x:T; }}
                    Storage :: struct(T: Type) {{ x:T; }}
                    Root :: struct {{ {members} }}
                    probe :: () -> bool {{
                        v: Storage(int);
                        i := type_info(Root);
                        return i.members.count == 4 && v.x == 0;
                    }}
                    #assert #run probe();
                "#
                ));
                let storage = world
                    .defs
                    .iter()
                    .find(|def| def.name == SymId::intern("Storage"))
                    .unwrap()
                    .nominal
                    .unwrap()
                    .0;
                assert!(world.template_shape(storage).is_err());
                world.ctfe_preparations
            };
            let one = preparations("a:A(int); b:A(u64); c:A(u8); d:A(u16);");
            let four = preparations("a:A(int); b:B(int); c:C(int); d:D(int);");
            assert!(
                four <= one,
                "{four} preparations for four sources vs {one} for one"
            );
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn mandatory_cohort_does_not_initialize_the_second_entries_scalar_early() {
        use jai_jir::Effect::{Allocate, ReadMemory, WriteMemory};
        use jai_jir::ForeignUseSite;

        jai_base::run_on_compiler_stack(|| {
            let config = SessionConfig {
                module_dirs: vec![Path::new(env!("CARGO_MANIFEST_DIR")).join("../../modules")],
                stack_trace: false,
                ..Default::default()
            };
            let path = Path::new("/cohort.jai");
            for middle in ["", "#run cast(s64) 19;"] {
                let mut world =
                    Workspace::new(path, &config, &config.initial_build_options()).unwrap();
                let mut roots = world.bootstrap(None).unwrap();
                let source = [
                    r#"
libc :: #system_library "c";
foreign_abs :: (n: s32) -> s32 #foreign libc "abs";
Op :: #type (n: s32) -> s32 #c_call;
scalar : Op : foreign_abs;
Token :: struct(T: Type, F: T) { x: int; }
inspect :: () -> s64 #no_context {
    td := type_info(Token(Op, scalar));
    return td.constant_storage.count;
}
#run cast(s64) 73;
"#,
                    middle,
                    "#run inspect();",
                ]
                .concat();
                let (file, FacetKey::FileIndex(unit)) =
                    world.add_named_program_source(path, &source).unwrap()
                else {
                    panic!("expected a program file outline");
                };

                // Check the adjacent mandatory bodies but defer their execution.
                // With a pure middle entry, leave inspect outside the checked prefix.
                let begin = world.evaluations.len();
                let demands = world.index_file(unit);
                let count = if middle.is_empty() { 2 } else { 3 };
                assert_eq!(world.evaluations.len(), begin + count);
                let id = |i: usize| EvalId::from_u32((begin + i) as u32);
                let entry = |id: EvalId| world.proc_facet(world.evaluations[id].proc);
                let ids = [id(0), id(1)];
                let entries = ids.map(entry);
                let excluded = (count == 3).then(|| entry(id(2)));
                roots.extend(demands.into_iter().filter(|key| {
                    !matches!(key, FacetKey::ComptimeEval(_)) && Some(*key) != excluded
                }));
                let mut runner = Runner::new(world, roots, 1, false, false, None);
                let mut ctfe = Comptime::new(&config);
                let (program, remap) = loop {
                    while runner.step_until_quiescent_or_yield(&mut ctfe) == SessionStep::Yielded {}
                    let diagnostics = runner.diagnostics();
                    assert!(diagnostics.is_empty(), "{diagnostics:?}");
                    assert!(!runner.workspace().has_errors());
                    let error = match runner.workspace_mut().prepare_ctfe(|inputs, publisher| {
                        jai_lower_jir::prepare_ctfe_entries(&entries, inputs, publisher)
                    }) {
                        Ok(candidate) => break candidate,
                        Err(error) => error,
                    };
                    let (key, siblings) =
                        error.missing_facets().unwrap_or_else(|| panic!("{error}"));
                    let mut progress = runner.demand_new(key);
                    for &key in siblings {
                        progress |= runner.demand_new(key);
                    }
                    assert!(progress, "unresolved cohort prerequisite: {error}");
                };
                let world = runner.workspace_mut();
                let tasks = ids.map(|id| {
                    let EvalSource::Mandatory(root) = world.evaluations[id].source else {
                        panic!("expected a mandatory #run");
                    };
                    let key = FacetKey::ComptimeEval(EvalKey::Site(id));
                    assert!(world.facets.get(key).is_none());
                    Task {
                        key,
                        file,
                        span: root.span,
                        priority: Default::default(),
                        lane: Lane::Coordinator,
                    }
                });
                if let Some(excluded) = excluded {
                    assert!(world.facets.get(excluded).is_none());
                }
                let types = entries.map(|entry| {
                    let key = remap.entry(entry).expect("missing cohort entry");
                    let summary = program.effects(key).expect("sealed effect summary");
                    assert!(
                        summary
                            .effects
                            .iter()
                            .all(|effect| matches!(effect, ReadMemory | WriteMemory | Allocate))
                    );
                    let body = LowerFacts::body(world, entry).unwrap();
                    world.pool.proc_sig(body.signature).returns.clone()
                });
                assert!(ctfe.working_machine().is_none());
                let first =
                    world.try_batched_eval(&mut ctfe, tasks[0], ids[0], entries[0], &types[0]);
                if excluded.is_none() {
                    assert!(first.is_none(), "batched a later initializer");
                    assert!(ctfe.working_machine().is_none());
                    assert!(remap.frontier_sensitive());
                    let (empty, imports) = remap.global_data().expect("descriptor-only carrier");
                    assert!(empty.bytes.is_empty());
                    assert!(empty.roots.is_empty());
                    assert!(empty.allocations.is_empty());
                    assert!(empty.relocations.is_empty());
                    assert!(imports.is_empty());
                    let globals = program.ctfe_globals().expect("sealed initializer");
                    assert!(globals.foreign.is_empty());
                    let descriptors = globals.descriptors.as_ref().unwrap();
                    assert!(descriptors.arrays.is_empty());
                    assert_eq!(descriptors.foreign.len(), 1);
                    let binding = &descriptors.foreign[0];
                    assert_eq!(binding.request().symbol().as_ref(), "abs");
                    assert!(matches!(binding.site(), ForeignUseSite::Descriptor { .. }));

                    let report = world.evaluate(&mut ctfe, tasks[0], ids[0]);
                    assert_run_result(world, report, 73);
                } else {
                    assert!(!remap.frontier_sensitive());
                    assert!(program.ctfe_globals().is_none());
                    assert_run_result(world, first.expect("the two pure entries can batch"), 73);
                    let second =
                        world.try_batched_eval(&mut ctfe, tasks[1], ids[1], entries[1], &types[1]);
                    assert_run_result(world, second.expect("second pure entry"), 19);
                }
            }
        });
    }

    #[cfg(target_os = "linux")]
    fn assert_run_result(world: &Workspace, report: Report, expected: i64) {
        let results = match report.outcome {
            Outcome::Ready(Value::Run(results)) => results,
            Outcome::Error(diag) => panic!("mandatory #run failed: {diag:?}"),
            _ => panic!("expected a ready mandatory #run"),
        };
        assert_eq!(results.len(), 1);
        let value = world.pool.const_view(results[0].value);
        assert_eq!(value, ConstView::I64(expected));
    }

    #[test]
    fn runs256_preflights_context_once_without_skipping_activations() {
        use std::fmt::Write as _;
        jai_base::run_on_compiler_stack(|| {
            let mut source = String::from("leaf :: (x:int) -> int { return x + 1; }\n");
            for i in 0..256 {
                writeln!(source, "a{i} :: #run leaf({i});").unwrap();
            }
            source.push_str("#assert a0 == 1 && a255 == 256;\n");
            let world = check(&source);
            assert!(
                world.ctfe_preparations < 16,
                "{} preparations",
                world.ctfe_preparations
            );
        });
    }
}
