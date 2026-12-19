//! An invocation doesn't consume the destination hint. Share it inside one
//! argument selection, before result selection, template specialization and
//! conversions. Syntax capture (`Code`) never requests an invocation.

use super::*;

/// A literal that supplied its own result owns any nominal declarations
/// and type-producing #runs in that body. Keep that identity across the
/// evidence rollback, not the provisional expression rows or conversions.
#[derive(Default)]
pub(in crate::body) enum SuppliedArrows {
    #[default]
    Inactive,
    Inferring(LocalExprId, Option<Box<Arrows>>),
    Rematching(Box<Arrows>),
}

type Arrows = FxHashMap<LocalExprId, Option<InferredArrow>>;

pub(in crate::body) struct InferredArrow {
    closed: AnonymousProcRef,
    proc: ProcId,
    interfaces: SmallVec<[Option<ParameterInterface>; 4]>,
}

impl SuppliedArrows {
    pub(super) fn new(inputs: CallInputs<'_>) -> Self {
        match inputs {
            CallInputs::Authored(id, ..) => Self::Inferring(id, None),
            CallInputs::Prepared(..) => Self::Inactive,
        }
    }

    pub(in crate::body) fn record(
        &mut self,
        ir: &Fragment,
        site: AnonymousProcRef,
        proc: ProcId,
        signature: ProcSigId,
        interfaces: SmallVec<[Option<ParameterInterface>; 4]>,
    ) {
        let Self::Inferring(call, arrows) = self else {
            return;
        };
        // Only direct argument roots participate, never expressions under
        // another operand. Index once, only on the first inferred literal.
        let arrows = arrows.get_or_insert_with(|| {
            let ExprView::Call { args, .. } = ir.expr(*call) else {
                unreachable!("authored call")
            };
            Box::new(
                ir.list(args)
                    .filter(|a| {
                        !a.after_context_separator
                            && matches!(ir.expr(a.value), ExprView::Lambda { .. })
                    })
                    .map(|a| (a.value, None))
                    .collect(),
            )
        });
        if let Some(slot) = arrows.get_mut(&site.expr) {
            *slot = Some(InferredArrow {
                closed: AnonymousProcRef {
                    signature,
                    infer_return: false,
                    ..site
                },
                proc,
                interfaces,
            });
        }
    }

    pub(super) fn begin_rematch(&mut self) {
        *self = match std::mem::take(self) {
            Self::Inferring(_, Some(arrows)) => Self::Rematching(arrows),
            _ => Self::Inactive,
        };
    }

    pub(in crate::body) fn rematch(
        &self,
        site: AnonymousProcRef,
        interfaces: &[Option<ParameterInterface>],
    ) -> Option<ProcId> {
        let Self::Rematching(arrows) = self else {
            return None;
        };
        let arrow = arrows.get(&site.expr)?.as_ref()?;
        (arrow.closed == site && arrow.interfaces.as_slice() == interfaces).then_some(arrow.proc)
    }
}

// Capture demand here, not at selection entry: `$` operands switch to static
// evaluation, and #procedure_of_call enters a type query before selection.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct Invocation {
    prefix: usize,
    id: LocalExprId,
    purpose: CallPurpose,
    demand: ExpressionDemand,
    evaluation: EvaluationContext,
    fold: bool,
    unreachable: bool,
}

struct SavedInvocation {
    value: Val,
    rows: Arc<Rows>,
    inputs: Option<Arc<probe::Inputs>>,
    position: usize,
    caller: Option<Box<(usize, CallerEffects)>>,
}

impl SavedInvocation {
    fn attach(&self, draft: &mut BodyDraft, live: &mut Option<LivePrefix>) {
        draft.rows.attach(&self.rows);
        if let Some(inputs) = &self.inputs {
            draft.rows.attach_inputs(inputs);
        }
        if let Some((id, caller)) = self.caller.as_deref() {
            draft.apply_caller_effects(caller);
            *live = Some(LivePrefix {
                id: *id,
                end: CallerEnd::of(draft),
                revision: draft.scope_revision,
            });
        }
    }
}

// A saved invocation has a fixed predecessor in its key. Its own ID thus
// identifies the ordered chain of effects, not just the last expression.
struct LivePrefix {
    id: usize,
    end: CallerEnd,
    revision: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct CallerEnd {
    lexical: usize,
    locals: usize,
    exports: usize,
    blocks: usize,
    imports: Option<ScopeId>,
}

impl CallerEnd {
    fn of(draft: &BodyDraft) -> Self {
        Self {
            lexical: draft.lexical.len(),
            locals: draft.locals.len(),
            exports: draft.pending_exports.len(),
            blocks: draft.local_blocks.len(),
            imports: draft.import_scope,
        }
    }

    // Share only the same closed operand effects a ranked winner can commit.
    // Never replay block, forward-initializer or sibling-index bookkeeping.
    fn closed_operand(&self, draft: &BodyDraft) -> bool {
        self.blocks == draft.local_blocks.len()
            && draft.lexical[self.lexical..]
                .iter()
                .all(|change| matches!(change, LexicalChange::Name(..) | LexicalChange::Import(_)))
    }
}

pub(in crate::body) struct OperandInvocations {
    base: CallerEnd,
    // Nested calls replace the invocation cache, not the outer trial. A
    // detached request inside either still sees its caller's publications.
    pub(in crate::body) root: (usize, usize),
    live: Option<LivePrefix>,
    next_prefix: usize,
    paused: bool,
    entries: FxHashMap<Invocation, Box<Checked<SavedInvocation>>>,
}

impl OperandInvocations {
    pub(super) fn new(check: &BodyChecker<'_, '_>) -> Self {
        let base = CallerEnd::of(check.draft);
        Self {
            base,
            root: check
                .invocations
                .as_ref()
                .map_or((base.lexical, base.exports), |outer| outer.root),
            live: None,
            next_prefix: 1,
            paused: false,
            entries: FxHashMap::default(),
        }
    }

    fn prefix(&self, end: CallerEnd, revision: u64) -> Option<usize> {
        // Trials cannot pop the base. Beyond it, reject intervening appends
        // (changed end) and pop-then-replace (changed revision). A retry
        // proves its prefix afresh by attaching the same cached effects.
        if end == self.base {
            return Some(0);
        }
        let live = self.live.as_ref()?;
        (live.end == end && live.revision == revision).then_some(live.id)
    }
}

impl BodyChecker<'_, '_> {
    /// With a suspended lookup suffix, the visible end could equal `base`
    /// even though storage reservations differ. Keep the selection installed
    /// (it still owns child rows), but neither use nor populate its cache.
    pub(super) fn uncached_operand<T>(
        &mut self,
        check: impl FnOnce(&mut Self) -> Checked<T>,
    ) -> Checked<T> {
        let Some(scope) = &mut self.invocations else {
            return self.transaction(check);
        };
        let paused = std::mem::replace(&mut scope.paused, true);
        let result = self.transaction(check);
        self.invocations
            .as_mut()
            .expect("enclosing selection")
            .paused = paused;
        result
    }

    pub(in crate::body) fn invoke(
        &mut self,
        id: LocalExprId,
        callee: LocalExprId,
        args: List<CallArg>,
        span: TextRange,
        purpose: CallPurpose,
    ) -> Checked<Val> {
        let Some(scope) = &mut self.invocations else {
            return self.call_expr(id, callee, args, span, purpose);
        };
        if scope.paused {
            return self.call_expr(id, callee, args, span, purpose);
        }
        let before = CallerEnd::of(self.draft);
        let Some(prefix) = scope.prefix(before, self.draft.scope_revision) else {
            return self.call_expr(id, callee, args, span, purpose);
        };
        let key = Invocation {
            prefix,
            id,
            purpose,
            demand: self.demand,
            evaluation: self.evaluation,
            fold: self.fold,
            unreachable: self.unreachable_arm,
        };
        if let Some(entry) = scope.entries.get_mut(&key) {
            let saved = match entry.as_mut() {
                Ok(saved) => saved,
                Err(error) => return Err((*error).clone()),
            };
            // Within this selection, an attachment remains in the same slot
            // until rollback or trial extraction. A second live use (rather
            // than a retry) needs its own rows. Nested selections have their
            // own cache, dropped before their products can be rebased.
            let children = &self.draft.rows.children;
            if !children
                .get(saved.position)
                .is_some_and(|child| Arc::ptr_eq(&child.rows, &saved.rows))
            {
                saved.position = children.len();
                saved.attach(self.draft, &mut scope.live);
                return Ok(saved.value);
            }
        }

        // Another selection can nest here, but this cache must not also
        // own subexpressions of the invocation whose rows it is saving.
        scope.paused = true;
        let mark = self.draft.checkpoint();
        let result = self.call_expr(id, callee, args, span, purpose);
        let scope = self.invocations.as_mut().expect("enclosing selection");
        scope.paused = false;
        let unchanged = before == CallerEnd::of(self.draft);
        match &result {
            Ok(value) if unchanged || before.closed_operand(self.draft) => {
                let caller = (!unchanged).then(|| {
                    let id = scope.next_prefix;
                    scope.next_prefix = id.checked_add(1).expect("invocation prefix overflow");
                    Box::new((id, self.draft.take_caller_effects(&mark)))
                });
                let mut rows = self.draft.rows.take_after(mark.rows);
                let saved = SavedInvocation {
                    value: *value,
                    inputs: rows.share_inputs(),
                    rows: Arc::new(rows),
                    position: mark.rows.children,
                    caller,
                };
                saved.attach(self.draft, &mut scope.live);
                scope.entries.insert(key, Box::new(Ok(saved)));
            },
            Err(error @ CheckError::Invalid(..)) if unchanged => {
                scope.entries.insert(key, Box::new(Err(error.clone())));
            },
            _ => {},
        }
        result
    }
}
