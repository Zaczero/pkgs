//! A #modify result is a write-once specialization decision. The hook owns a
//! normal checked body; execution starts only after its complete CTFE closure.

use jai_check::rules::generics::{PolyBindings, specialize_type};
use jai_check::{BodyDraft, ModifyKey, ParameterBinder, ParameterHeader, modify_signature};
use jai_intern::{ConstView, PolyArg};
use jai_lower_jir::{CtfePlan, prepare_ctfe_with_arguments};

use super::*;
use crate::ctfe::{CallError, ModifyBinding, ModifyResult};

pub(super) struct Hook {
    pub scope: ScopeId,
    pub proc: ProcId,
    pub demand: instantiation::Demand,
}

pub(crate) enum Decision {
    Accepted(jai_intern::PolyArgsId),
    Rejected(Box<str>),
}

impl Workspace {
    pub(super) fn modify_decision(&self, key: ModifyKey) -> Fact<&Decision> {
        self.ready(FacetKey::ModifyHook(key), |value| match value {
            Value::Modify(decision) => Some(decision),
            _ => None,
        })
    }

    pub(super) fn admit_modify(
        &mut self,
        key: ModifyKey,
        caller: &mut instantiation::Caller,
    ) -> Result<(), String> {
        if self.modify_hooks.contains_key(&key) {
            return Ok(());
        }
        let def = key.decl;
        // A fresh hook specializes a body before its output row is known.
        // Count nested demands on that body, even if the hook later rejects
        // or merges. The accepted instance uses the original caller too,
        // so the hook and instance occupy one level, not two.
        let demand = self.new_demand(def, caller)?;
        let decl = self.defs[def];
        let inputs = self.pool.modify_inputs(key.inputs);
        let (anchor, inline) = match self.header(HeaderKey::Decl(def)) {
            Ok(Header::Aggregate(header)) => {
                if header.binding_count(&self.pool) != inputs.len() {
                    return Err("#modify signature does not match the pre-modify bindings".into());
                }
                (header.modify(), false)
            },
            Ok(Header::Procedure(header)) => {
                let inline =
                    header.params.iter().any(|p| {
                        matches!(p.interface, Some(jai_check::ParameterInterface::Inline(_)))
                    }) && self
                        .parameter_rows(def, inputs.iter().copied())?
                        .into_iter()
                        .any(|((_, binder), arg)| {
                            matches!(arg, Some(PolyArg::Const(_)))
                                && matches!(
                                    binder.declaration().1,
                                    Some(jai_check::ParameterInterface::Inline(_))
                                )
                        });
                (
                    self.authored_procedure_header(def)
                        .and_then(|header| header.modify),
                    inline,
                )
            },
            _ => return Err("#modify owner has no checked template header".into()),
        };
        let anchor = anchor.ok_or("template lacks a #modify body anchor")?;
        let fragment = self
            .declaration_fragment(def)
            .ok_or("#modify owner has no declaration fragment")?
            .lower_syntax_body(anchor)
            .ok_or("#modify body could not be lowered")?;
        let scope = if inline {
            self.modify_parameter_scope(key)?
        } else {
            decl.scope
        };
        let span = fragment.span();
        let body = self.reserve_fragment(decl.file);
        assert!(
            self.fragments
                .insert(body.to_u32(), Box::new(fragment))
                .is_ok()
        );
        let proc = self.issue_procedure(Procedure {
            origin: ProcOrigin::Modify(key),
            file: decl.file,
            span,
            body,
        });
        self.modify_hooks.insert(key, Hook {
            scope,
            proc,
            demand,
        });
        self.register(
            decl.file,
            span,
            self.proc_facet(proc),
            Lane::Pure,
            4,
            proc.to_u32(),
        );
        self.register(
            decl.file,
            span,
            FacetKey::ModifyHook(key),
            Lane::Coordinator,
            5,
            proc.to_u32(),
        );
        Ok(())
    }

    /// Materialize only the mutable input slots, not the eventual procedure
    /// signature: the hook itself can supply or replace result types. This is
    /// part of checking the body so aggregate projections can demand and wait.
    pub(super) fn check_modify(
        &self,
        key: ModifyKey,
        task: Task,
        proc: ProcId,
        revision: u16,
        draft: Option<Box<BodyDraft>>,
    ) -> Report {
        let inputs = self.pool.modify_inputs(key.inputs);
        let rows = match self.header(HeaderKey::Decl(key.decl)) {
            Ok(Header::Aggregate(header)) => header
                .specialization_binders(&self.pool)
                .zip(inputs.iter().copied())
                .collect(),
            Ok(Header::Procedure(_)) => match self.parameter_rows(key.decl, inputs.iter().copied())
            {
                Ok(rows) => rows,
                Err(reason) => return self.unsupported(task, reason),
            },
            _ => unreachable!("admitted #modify template"),
        };
        let mut bindings = PolyBindings::default();
        for &((name, binder), arg) in &rows {
            if let Some(arg) = arg
                && !binder.is_runtime(arg)
                && !bindings.bind(name, arg)
            {
                return self
                    .unsupported(task, format!("conflicting procedure bindings for ${name}"));
            }
        }
        self.with_projection_reader(task, |reader| {
            let mut params = SmallVec::<[_; 4]>::with_capacity(rows.len());
            for ((name, binder), arg) in rows {
                let (ty, interface) = if let Some(arg @ PolyArg::Const(_)) = arg {
                    let (declared, interface) = binder.declaration();
                    let (_, ty) = match self.poly_binding_value(name, declared, arg) {
                        Ok(binding) => binding,
                        Err(reason) => return self.unsupported(task, reason),
                    };
                    let ty = match specialize_type(self, ty, &bindings, reader) {
                        Ok(Ok(ty)) => ty,
                        Ok(Err(reason)) => return self.unsupported(task, reason.render(self)),
                        Err(wait) => {
                            let mut report = self.wait(wait, task.span);
                            report.draft = draft;
                            return report;
                        },
                    };
                    (ty, interface)
                } else {
                    // Open slots, type binders and runtime $$ arguments carry Type.
                    (TypeId::TYPE, None)
                };
                params.push(ParameterHeader {
                    interface,
                    stage: jai_check::BindingStage::INDEPENDENT,
                    using: false,
                    name,
                    ty,
                    default: None,
                    binder: ParameterBinder::Runtime,
                });
            }
            let signature = modify_signature(&self.pool, &params);
            self.check_procedure_body(task, proc, revision, draft, (signature, &params, &[]))
        })
    }

    pub(super) fn evaluate_modify(
        &mut self,
        ctfe: &mut Comptime,
        task: Task,
        key: ModifyKey,
    ) -> Report {
        match self.pending_evaluations.remove(&task.key) {
            Some(PendingEvaluation::Methods(work)) => {
                if let Some(report) = self.prepare_methods(task, work) {
                    return report;
                }
            },
            Some(PendingEvaluation::ModifyOutputs(row)) => {
                return self.publish_modify(task, key, row);
            },
            None => {},
            Some(PendingEvaluation::Code(wait)) => {
                let crate::ctfe::CodeWait::Modify { read, outputs } = *wait else {
                    unreachable!("#modify owns the wait")
                };
                let result = ctfe.modify_stop(Ok(read.into_stop()), self, *outputs);
                return self.finish_modify(task, key, result);
            },
        }
        let hook = &self.modify_hooks[&key];
        let entry = self.proc_facet(hook.proc);
        let Some(ready) = LowerFacts::body(self, entry) else {
            return self.wait(entry.into(), task.span);
        };
        let actuals = self.pool.modify_inputs(key.inputs);
        if actuals
            .iter()
            .any(|arg| matches!(arg, Some(PolyArg::Type(_))))
        {
            let mut shapes = SmallVec::<[_; 24]>::new();
            for name in super::native_demands::reflection_descriptors() {
                let facet = match self.preload_descriptor(name) {
                    Ok(Some(nominal)) => FacetKey::AggregateShape(nominal),
                    Ok(None) => continue,
                    Err(owner) => owner,
                };
                if !matches!(self.facets.get(facet), Some(FacetSlot::Ready(_)))
                    && !shapes.contains(&facet)
                {
                    shapes.push(facet);
                }
            }
            if let Some(first) = shapes.pop() {
                let mut report = self.wait(first.into(), task.span);
                report.demands.extend(shapes);
                return report;
            }
        }
        let mut arguments = SmallVec::<[_; 4]>::new();
        let mut slots = SmallVec::<[_; 4]>::new();
        let parameters = ready
            .body
            .modify_slots(&self.pool)
            .expect("checked #modify body");
        for (slot, &arg) in parameters.zip(actuals) {
            let param = &ready.body.locals[slot];
            let (value, role) = match arg {
                // Only an open Type slot can enter a hook without a descriptor.
                None => (ConstId::NULL, ModifyBinding::OpenType),
                Some(PolyArg::Type(ty)) => (
                    self.pool.intern_const(ConstView::Type(ty)),
                    ModifyBinding::Type,
                ),
                Some(PolyArg::Const(id)) => (id, ModifyBinding::Constant(param.ty)),
            };
            arguments.push((param.ty, value));
            slots.push((param.name, role));
        }
        let (program, remap, arguments) = match self.prepare_ctfe(|inputs, publisher| {
            prepare_ctfe_with_arguments(&CtfePlan { entry }, inputs, &arguments, publisher)
        }) {
            Ok(prepared) => prepared,
            Err(error) if let Some(report) = self.lowering_report(&error, task) => {
                return report;
            },
            Err(error) => return self.unsupported(task, format!("#modify preparation: {error}")),
        };
        let result = ctfe.call_modify(program, self.target, self, arguments, slots, remap);
        self.finish_modify(task, key, result)
    }

    fn finish_modify(
        &mut self,
        task: Task,
        key: ModifyKey,
        result: Result<ModifyResult, CallError>,
    ) -> Report {
        match result {
            Ok(ModifyResult::Blocked(key, wait)) => self.park_code(task, key, wait),
            Ok(ModifyResult::Accepted(post)) => self.publish_modify(task, key, post),
            Ok(ModifyResult::Rejected(reason)) => {
                Outcome::Ready(Value::Modify(Decision::Rejected(reason))).into()
            },
            Err(CallError::Exited(code)) => Outcome::Exited(code).into(),
            Err(CallError::Interrupted) => Outcome::Interrupted.into(),
            Err(CallError::Fault(error)) => {
                Outcome::error(self.ctfe_fault(task, "CTFE_MODIFY", "#modify", error)).into()
            },
        }
    }

    fn publish_modify(&mut self, task: Task, key: ModifyKey, post: Vec<PolyArg>) -> Report {
        let hook = &self.modify_hooks[&key];
        let ready = LowerFacts::body(self, self.proc_facet(hook.proc)).expect("completed hook");
        let report = self.with_projection_reader(task, |reader| {
            let decision = match jai_check::body::check_modify_outputs(
                self,
                (ready.fragment, hook.scope),
                ready.body,
                reader,
                &post,
            ) {
                Ok(Ok(args)) => Decision::Accepted(args),
                Ok(Err(reason)) => Decision::Rejected(reason.render(self).into_boxed_str()),
                Err(wait) => return self.wait(wait, task.span),
            };
            Outcome::Ready(Value::Modify(decision)).into()
        });
        if matches!(report.outcome, Outcome::Blocked(..)) {
            assert!(
                self.pending_evaluations
                    .insert(task.key, PendingEvaluation::ModifyOutputs(post))
                    .is_none()
            );
        }
        report
    }
}
