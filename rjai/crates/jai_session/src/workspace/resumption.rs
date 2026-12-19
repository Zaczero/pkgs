//! A callback probe owns its selected inputs. Bind a fresh
//! fragment to the corresponding frame at normal admission, without
//! replaying a probe or reusing its provisional lexical scope.

use std::sync::Arc;

use jai_check::body::{InferredInput, InlineSource, ProbeFrame, ProbeInputs};
use jai_check::{AnonymousProcRef, AnonymousTypeRef, LocalRun};
use jai_ir::{FragmentOrigin, FragmentRoot};

use super::*;

pub(super) enum Run {
    Value(EvalId),
    Body(FacetKey),
}

impl Workspace {
    pub(super) fn body_inputs(&self, key: FacetKey) -> Option<&Arc<ProbeInputs>> {
        match self.facets.get(key) {
            Some(FacetSlot::Ready(Value::BodyCheck(_, inputs))) => inputs.as_ref(),
            Some(FacetSlot::InferenceInput(..)) => self.retries.prefixes.get(&key),
            _ => None,
        }
    }

    fn original(&self, fragment: FragmentId) -> FragmentId {
        self.resumed_inputs
            .get(&fragment)
            .map_or(fragment, ProbeFrame::original)
    }

    fn same_declaration(&self, earlier: DefId, current: DefId) -> bool {
        earlier == current
            || matches!((self.local_proc_owners.get(&earlier), self.local_proc_owners.get(&current)),
            (Some(old), Some(new)) if old.fragment == self.original(new.fragment)
                && self.defs[earlier].span == self.defs[current].span)
    }

    pub(super) fn inferred_run(&self, request: LocalRun) -> Option<Run> {
        let inputs = self.resumed_inputs.get(&request.site.fragment)?;
        let mut body = None;
        for input in inputs.at(request.site.id.to_u32()) {
            let (InferredInput::Run(read) | InferredInput::RunBody(read, ..)) = input else {
                continue;
            };
            // A suspended prefix is not an authoritative selection. Match
            // the actual read's publications, not the producer's first use.
            if inputs.suspended()
                && read.context
                    != request.context.map(|id| {
                        self.argument_contexts
                            .remap_origins(id, |f| self.original(f))
                    })
            {
                continue;
            }
            // Trial lookup is publication-sensitive. Resumption is not a
            // lookup: the winning probe already consumed the value here,
            // even if #modify changes which declaration an input would see.
            let eval = self.evaluations[read.eval];
            if let EvalSource::Local {
                request: producer, ..
            } = eval.source
                && producer.kind == request.kind
            {
                if let InferredInput::RunBody(_, check, revision) = input {
                    body = Some(Run::Body(check.facet(eval.proc, revision)));
                } else {
                    return Some(Run::Value(read.eval));
                }
            }
        }
        body
    }

    pub(super) fn inferred_aggregate(&self, site: AnonymousTypeRef) -> Option<TypeId> {
        self.resumed_inputs
            .get(&site.fragment)?
            .at(site.id.to_u32())
            .find_map(|input| match input {
                InferredInput::Aggregate(_, ty) => Some(ty),
                _ => None,
            })
    }

    fn inferred_literal(&self, site: AnonymousProcRef) -> Option<ProcId> {
        if let Some(&origin) = self.generic_scopes.default_origins.get(&site.fragment)
            && let FragmentRoot::Expression(root) =
                self.fragments.get(site.fragment.to_u32())?.root()
            && root == site.expr
        {
            return match origin {
                DefaultOrigin::Inferred { input, .. } => input.callback,
                DefaultOrigin::Evaluated { inferred, .. } => inferred?.callback,
            };
        }
        // A nested literal can have different callable interpretations
        // at the same occurrence. Match its checked signature.
        self.resumed_inputs
            .get(&site.fragment)?
            .at(site.expr.to_u32())
            .find_map(|input| match input {
                InferredInput::Arrow(_, signature, proc) if signature == site.signature => {
                    Some(proc)
                },
                _ => None,
            })
    }

    pub(super) fn resume_literal(&mut self, site: AnonymousProcRef, body: FragmentId) {
        if let Some(probe) = site.inferred.or_else(|| self.inferred_literal(site)) {
            self.resume_body(FacetKey::BodyCheck(probe, 0), body);
        }
    }

    pub(super) fn resume_run(&mut self, request: LocalRun, body: FragmentId) {
        if let Some(Run::Body(key)) = self.inferred_run(request) {
            self.resume_body(key, body);
        }
    }

    fn resume_body(&mut self, key: FacetKey, body: FragmentId) {
        let inputs = self
            .body_inputs(key)
            .expect("probe with retained inputs")
            .root();
        self.resumed_inputs.insert(body, inputs);
    }

    fn same_insertion(&self, old: FragmentId, new: FragmentId) -> bool {
        let get = |id: FragmentId| self.fragments.get(id.to_u32()).expect("admitted insertion");
        let (before, after) = (get(old), get(new));
        match (before.origin(), after.origin()) {
            (FragmentOrigin::InsertText { .. }, FragmentOrigin::InsertText { .. }) => {},
            (
                FragmentOrigin::InsertCode { capture: a, .. },
                FragmentOrigin::InsertCode { capture: b, .. },
            ) if a.index == b.index
                && (a.fragment == b.fragment || a.fragment == self.original(b.fragment)) => {},
            _ => return false,
        }
        before.span() == after.span() && before.source() == after.source()
    }

    pub(super) fn resume_inline(
        &mut self,
        site: NodeRef,
        fragment: FragmentId,
        source: InlineSource,
    ) {
        self.retry_expansion(site, fragment, source);
        let Some(inputs) = self.resumed_inputs.get(&site.fragment) else {
            return;
        };
        let declaration = |proc| {
            self.authored_definition(self.procs[proc].origin)
                .expect("expansion producer")
        };
        let child = inputs.child(site.index, |old, original| match (old, source) {
            (InlineSource::Call(a), InlineSource::Call(b))
            | (InlineSource::For(a), InlineSource::For(b)) => {
                self.same_declaration(declaration(a), declaration(b))
            },
            (InlineSource::Insert, InlineSource::Insert) => self.same_insertion(original, fragment),
            _ => false,
        });
        if let Some(child) = child {
            self.resumed_inputs.insert(fragment, child);
        }
    }
}

/// While inference is still required, pair frames for exact evaluation
/// lookup. Only if a witness makes further probing unnecessary does the
/// final callback inherit the suspended prefix instead.
#[derive(Default)]
pub(super) struct RetryFrames {
    pub(super) prefixes: Map<FacetKey, Arc<ProbeInputs>>,
    // Signature fragments are shared; a retry scope belongs to one slot.
    defaults: Map<ScopeId, (FragmentId, ScopeId)>,
    // Detached and expanded fragments are private to an admission.
    children: Map<FragmentId, (ScopeId, FragmentId, ScopeId)>,
}

impl RetryFrames {
    pub(super) fn root(&mut self, source: NodeRef, scope: ScopeId, previous: ScopeId) {
        self.defaults.insert(scope, (source.fragment, previous));
    }

    pub(super) fn child(
        &mut self,
        body: FragmentId,
        scope: ScopeId,
        old: FragmentId,
        previous: ScopeId,
    ) {
        self.children.insert(body, (scope, old, previous));
    }

    fn previous(&self, fragment: FragmentId, scope: ScopeId) -> Option<(FragmentId, ScopeId)> {
        if let Some(&(current, old, prior)) = self.children.get(&fragment) {
            return (current == scope).then_some((old, prior));
        }
        let &(source, prior) = self.defaults.get(&scope)?;
        (source == fragment).then_some((source, prior))
    }
}

impl Workspace {
    fn previous_context(
        &self,
        context: jai_check::ArgumentContextId,
    ) -> jai_check::ArgumentContextId {
        self.argument_contexts.remap_origins(context, |fragment| {
            self.retries
                .children
                .get(&fragment)
                .map_or(fragment, |&(_, old, _)| old)
        })
    }

    pub(super) fn previous_run(&self, mut request: LocalRun) -> Option<EvalId> {
        (request.site.fragment, request.activation) = self
            .retries
            .previous(request.site.fragment, request.activation)?;
        request.context = request.context.map(|id| self.previous_context(id));
        self.local_runs.get(request)
    }

    pub(super) fn retry_literal(
        &mut self,
        mut site: AnonymousProcRef,
        body: FragmentId,
        scope: ScopeId,
    ) {
        let Some(parent) = self.retries.previous(site.fragment, site.owner_scope) else {
            return;
        };
        (site.fragment, site.owner_scope) = parent;
        site.context = site.context.map(|id| self.previous_context(id));
        if let Some(&index) = self.anonymous_proc_map.get(&site) {
            let old = &self.anonymous_procs[index as usize];
            self.retries
                .child(body, scope, self.procs[old.proc].body, old.scope);
        }
    }

    pub(super) fn retry_insertion(
        &mut self,
        mut request: jai_check::InsertRequest,
        fragment: FragmentId,
    ) {
        let Some(parent) = self
            .retries
            .previous(request.site.fragment, request.insertion_scope)
        else {
            return;
        };
        (request.site.fragment, request.insertion_scope) = parent;
        if let Some(&old) = self.insertions.requests.get(&request) {
            self.retry_inline(fragment, old);
        }
    }

    fn retry_expansion(&mut self, site: NodeRef, fragment: FragmentId, source: InlineSource) {
        let Some(&(_, parent, _)) = self.retries.children.get(&site.fragment) else {
            return;
        };
        let previous = match source {
            InlineSource::Call(proc) => self.expansions.get(&(
                jai_ir::ExprRef {
                    fragment: parent,
                    id: jai_ir::LocalExprId::from_u32(site.index),
                },
                proc,
            )),
            InlineSource::For(proc) => self.generic_scopes.for_expansions.get(&(
                jai_check::StmtRef {
                    fragment: parent,
                    id: jai_ir::LocalStmtId::from_u32(site.index),
                },
                proc,
            )),
            InlineSource::Insert => None,
        };
        if let Some(plan) = previous {
            self.retry_inline(fragment, plan.fragment);
        }
    }

    fn retry_inline(&mut self, fragment: FragmentId, old: FragmentId) {
        self.retries.child(
            fragment,
            self.expansion_scopes[&fragment],
            old,
            self.expansion_scopes[&old],
        );
    }
}
