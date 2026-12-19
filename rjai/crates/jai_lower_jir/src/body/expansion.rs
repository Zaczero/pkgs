//! Lexical frames for expansion and insertion. Frames retain disjoint checked
//! local IDs but share one JIR builder and one CFG cursor.

use jai_ir::{InsertHook, LocalDirectiveId};

use super::*;

#[derive(Clone, Copy)]
pub(super) enum FrameKind {
    Procedure(ProcSigId),
    Expansion {
        return_to: BlockId,
        signature: ProcSigId,
    },
    Insertion,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct FrameId(std::num::NonZeroUsize);

impl FrameId {
    pub(super) const ROOT: Self = Self(std::num::NonZeroUsize::MIN);

    pub(super) fn index(self) -> usize {
        self.0.get() - 1
    }
}

/// The VM can report every lexical entry; a physical stack-trace node
/// instead has exactly one procedure and filename. Keep its outermost site.
#[derive(Default)]
pub(super) struct Invocation {
    // Only splices inherit a lexical policy. Defaults and expansions use
    // their own declaration, even when entered from a suppressed block.
    inherited_checks: Option<crate::BodyChecks>,
    caller: Option<(
        jai_jir::OperationSource,
        jai_base::TextRange,
        jai_jir::InlineKind,
    )>,
    trace_line: Option<std::num::NonZeroU32>,
}

pub(super) struct Frame<'a> {
    pub(super) checked: &'a CheckedBody,
    pub(super) facts: BodyFacts,
    pub(super) checks: crate::BodyChecks,
    pub(super) source: Option<jai_jir::OperationSource>,
    pub(super) trace_line: Option<std::num::NonZeroU32>,
    pub(super) ir: &'a Fragment,
    pub(super) locals: IndexVec<LocalSlotId, Option<PlaceId>>,
    pub(super) outer: IndexVec<LocalSlotId, Option<jai_check::OuterLocal>>,
    pub(super) cleanups: Vec<Cleanup>,
    pub(super) loops: Vec<LoopExit>,
    pub(super) in_while_test: bool,
    pub(super) test_exports: Option<(usize, cleanup::ResourceId)>,
    pub(super) kind: FrameKind,
    pub(super) parent: Option<FrameId>,
    pub(super) continuation: Option<FrameId>,
    // Resume hooks and captured cleanups in their own lexical scopes.
    pub(super) debug_scope: Option<jai_jir::DebugScopeId>,
    pub(super) for_body_scope: Option<jai_jir::DebugScopeId>,
}

impl<'a> Frame<'a> {
    pub(super) fn new(
        checked: &'a CheckedBody,
        ir: &'a Fragment,
        kind: FrameKind,
        invocation: Invocation,
        builder: &mut FunctionBuilder,
        facts: &dyn crate::LowerFacts,
    ) -> Self {
        let mut outer = if checked.outer_declarations.is_empty() {
            IndexVec::default()
        } else {
            IndexVec::from_storage(vec![None; checked.locals.len()])
        };
        for &(slot, row) in &checked.outer_declarations {
            outer[slot] = Some(row);
        }
        Self {
            checked,
            outer,
            facts: BodyFacts::new(checked),
            checks: invocation.inherited_checks.unwrap_or_else(|| {
                facts.body_checks(FacetKey::Body(checked.proc, checked.revision))
            }),
            source: facts
                .debug_source(checked.fragment)
                .map(|src| builder.bind_operation_source(src, invocation.caller)),
            trace_line: invocation.trace_line,
            ir,
            locals: IndexVec::from_storage(vec![None; checked.locals.len()]),
            cleanups: Vec::new(),
            loops: Vec::new(),
            in_while_test: false,
            test_exports: None,
            kind,
            parent: None,
            continuation: None,
            debug_scope: builder.debug_scope(),
            for_body_scope: None,
        }
    }
}

/// The destination is fixed before unwinding. Operands are evaluated once,
/// even if an intervening action suspends or replaces this transfer.
pub(super) enum Transfer<R = Vec<ValueId>> {
    Return {
        owner: FrameId,
        values: R,
    },
    Branch {
        owner: FrameId,
        depth: usize,
        target: BlockId,
    },
}

/// Control transfers that need storage in the enclosing frame.
#[derive(Default)]
pub(super) struct InlineFacts<'a> {
    pub(super) exports_context: bool,
    pub(super) exports_bindings: bool,
    pub(super) exports_cleanup: rustc_hash::FxHashSet<Instance<'a>>,
    // A remove elsewhere must not make every slice live or allocate a stride.
    pub(super) removals: rustc_hash::FxHashSet<(Instance<'a>, LocalStmtId)>,
    pub(super) cycles: cleanup::Cycles<'a>,
}

pub(super) fn inline_facts(root: &CheckedBody) -> InlineFacts<'_> {
    let mut selected = InlineFacts::default();
    // Structural descent retains the path for siblings. A result default
    // changes its lexical parent, not the structural depth of the walk.
    let mut pending = smallvec::SmallVec::<[(&CheckedBody, usize, usize); 4]>::new();
    let mut path = smallvec::SmallVec::<[(&CheckedBody, usize); 4]>::new();
    pending.push((root, 0, 0));
    while let Some((body, level, parent)) = pending.pop() {
        selected.exports_bindings |= !body.outer_declarations.is_empty();
        path.truncate(level);
        path.push((body, parent));
        let ancestor = |distance| (0..distance).fold(level, |i, _| path[i].1);
        for (_, control) in &body.controls {
            let (owner, cycle, locals) = match *control {
                CheckedControl::Remove { depth, target } => {
                    selected
                        .removals
                        .insert((Instance(path[ancestor(depth)].0), target));
                    continue;
                },
                CheckedControl::PushContext { depth, cycle, .. } if depth != 0 => {
                    selected.exports_context = true;
                    (depth, cycle, false)
                },
                CheckedControl::ExpandDefer { depth, cycle } => (depth, cycle, true),
                _ => continue,
            };
            let mut exporting = level;
            for _ in 0..owner {
                selected.exports_cleanup.insert(Instance(path[exporting].0));
                exporting = path[exporting].1;
            }
            if let Some(cycle) = cycle {
                let source = match cycle {
                    CleanupCycle::Invocation => ancestor(owner - 1),
                    CleanupCycle::WhileTest(_) => ancestor(owner),
                };
                selected.cycles.require(path[source].0, cycle, locals);
            }
        }
        pending.extend(
            body.children()
                .map(|child| (child.body, level + 1, ancestor(child.skip))),
        );
    }
    selected
}

impl<'a> Body<'a, '_, '_> {
    pub(super) fn invocation(
        &mut self,
        span: jai_base::TextRange,
        kind: jai_jir::InlineKind,
    ) -> Invocation {
        Invocation {
            inherited_checks: matches!(kind, jai_jir::InlineKind::Insertion)
                .then_some(self.frame.checks),
            caller: self.frame.source.map(|source| (source, span, kind)),
            trace_line: self.frame.trace_line.or_else(|| {
                self.trace_line?;
                std::num::NonZeroU32::new(self.source_position(span.start).line + 1)
            }),
        }
    }

    /// Emit the checked expression in the caller, not a synthetic stack frame.
    /// A default can borrow a converted argument (or a temporary it constructs)
    /// as an Any, view or pointer that must remain valid during the call.
    pub(super) fn inline_default(
        &mut self,
        site: jai_base::TextRange,
        proc: ProcId,
        ty: TypeId,
        values: &[Option<ValueId>],
        places: &mut Vec<Option<PlaceId>>,
    ) -> Result<ValueId> {
        let key = self.selected_proc(proc)?;
        let facts = self.work.bridge.inputs.facts;
        let ready = facts.body(key).ok_or(LowerError::MissingReadyFacet(key))?;
        let FragmentRoot::Expression(root) = ready.fragment.root() else {
            return Err(invalid("default must be a checked expression"));
        };
        let mut frame = Frame::new(
            ready.body,
            ready.fragment,
            FrameKind::Insertion,
            self.invocation(site, jai_jir::InlineKind::ArgumentDefault),
            self.builder,
            facts,
        );
        let inputs = facts.default_inputs(proc);
        for &input in inputs.slots {
            use jai_check::ProjectedParameter::{Captured, Runtime, Template};
            // Share storage by source slot. A capture and a compacted runtime
            // argument can have the same numeric index in different layouts.
            let index = input as usize;
            let slot = LocalSlotId::from_u32(input);
            if index >= places.len() {
                places.resize(index + 1, None);
            }
            if places[index].is_none() {
                let ty = ready.body.locals[slot].ty;
                let parameter = inputs
                    .projection
                    .map_or(Runtime(input), |p| p.argument(index));
                let value = match parameter {
                    Captured(value) => self.constant(value, ty)?,
                    Runtime(projected) => {
                        // Direct calls retain the source prefix. If selection
                        // removed nothing before this default, both indices agree.
                        let argument = if values.len() == inputs.prefix as usize {
                            index
                        } else {
                            projected as usize
                        };
                        values
                            .get(argument)
                            .copied()
                            .flatten()
                            .ok_or(invalid("default input has no converted argument"))?
                    },
                    Template => return Err(invalid("template has no default input storage")),
                };
                let place = self.stack(ty)?;
                self.builder
                    .append_store(self.here()?, place, value, None)?;
                places[index] = Some(place);
            }
            frame.locals[slot] = places[index];
        }
        // An outward return in a nested expansion returns from this recipe,
        // never from the caller. Leaf expressions need no extra CFG block.
        let continuation = if ready.body.children().next().is_some() {
            let return_to = self.builder.create_block();
            frame.kind = FrameKind::Expansion {
                return_to,
                signature: ready.signature,
            };
            let ty = self.work.bridge.ty(ty)?;
            let value = self
                .builder
                .add_block_parameter(return_to, ty, ValueClass::Runtime)?;
            Some((return_to, value))
        } else {
            None
        };
        let inline = inline_facts(ready.body);
        let context_storage = self.context_storage;
        let context = self.builder.context_value();
        if inline.exports_context && context_storage.is_none() {
            self.allocate_context_storage()?;
        }
        let caller = std::mem::replace(&mut self.inline, inline);
        let frame_base = self.suspended.len();
        let result = self.with_child_frame(frame, |this| {
            let result = this.with_source_location(ready.fragment.expr_span(root), |this| {
                this.expr_as(root, Some(ty))
            });
            let Some((merge, value)) = continuation else {
                return result;
            };
            if let Some(result) = fallthrough(result)? {
                this.return_values(0, vec![result])?;
            }
            this.resume_value(merge)?;
            Ok(value)
        });
        // The recipe was checked as its own lexical root. All captures,
        // including nonlocal pushes and deferred actions, end at its boundary.
        self.inline = caller;
        self.suspended.truncate(frame_base);
        self.context_storage = context_storage;
        self.builder.set_context_value(context);
        result
    }

    pub(super) fn with_child_frame<T>(
        &mut self,
        mut child: Frame<'a>,
        lower: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        child.parent = Some(self.frame_id);
        self.suspended.push(Some(child));
        let child_id =
            FrameId(std::num::NonZeroUsize::new(self.suspended.len()).expect("child frame"));
        self.with_capture(child_id, |this, _| {
            this.with_cycle(CleanupCycle::Invocation, lower)
        })
    }

    /// Keep a stable frame slot after lowering its body: an ancestor's
    /// deferred action may still read the child's checked slots.
    pub(super) fn with_capture<T>(
        &mut self,
        id: FrameId,
        lower: impl FnOnce(&mut Self, FrameId) -> Result<T>,
    ) -> Result<T> {
        let inserted = self.frame_id;
        if inserted == id {
            return lower(self, inserted);
        }
        let capture = self.suspended[id.index()]
            .take()
            .expect("inactive capture frame");
        self.frame.debug_scope = self.builder.set_debug_scope(capture.debug_scope);
        self.suspended[inserted.index()] = Some(std::mem::replace(&mut self.frame, capture));
        self.frame_id = id;
        self.builder.set_trace_invocation(self.frame.trace_line);
        let result = lower(self, inserted);
        let prior = self.suspended[inserted.index()]
            .take()
            .expect("saved lexical frame");
        self.frame.debug_scope = self.builder.set_debug_scope(prior.debug_scope);
        self.suspended[id.index()] = Some(std::mem::replace(&mut self.frame, prior));
        self.frame_id = inserted;
        self.builder.set_trace_invocation(self.frame.trace_line);
        result
    }

    pub(super) fn frame_at(&self, id: FrameId) -> &Frame<'a> {
        if id == self.frame_id {
            &self.frame
        } else {
            self.suspended[id.index()]
                .as_ref()
                .expect("inactive lexical frame")
        }
    }

    pub(super) fn ancestor(&self, depth: u8) -> Result<FrameId> {
        let mut frame = self.frame_id;
        for _ in 0..depth {
            frame = self.frame_at(frame).parent.ok_or(LowerError::InvalidInput(
                "checked transfer exceeds lexical frame depth",
            ))?;
        }
        Ok(frame)
    }

    pub(super) fn outer_local(&mut self, depth: u8, slot: LocalSlotId) -> Result<PlaceId> {
        self.with_capture(self.ancestor(depth)?, |this, _| this.local(slot))
    }

    pub(super) fn defer(
        &mut self,
        stmt: LocalStmtId,
        depth: u8,
        cycle: Option<CleanupCycle>,
    ) -> Result<()> {
        let stmt = DeferredStmt {
            capture: self.frame_id,
            bindings: self.deferred_bindings(),
            id: stmt,
            checks: self.frame.checks,
        };
        if depth == 0 {
            self.frame.cleanups.push(Cleanup::Defer(stmt));
            return Ok(());
        }
        let destination = self.cleanup_destination(depth, cycle)?;
        self.export_storage(&destination)?;
        if let Some(scope) = destination.scope {
            return self.register(scope, cleanup::Action::Defer(stmt));
        }
        let active = self.register_cleanup()?;
        let site = self.capture_site(None, cleanup::Action::Defer(stmt), destination.lexical)?;
        self.with_capture(destination.owner, |this, _| {
            this.frame
                .cleanups
                .push(Cleanup::CapturedDefer { site, active });
            Ok(())
        })
    }

    fn register_cleanup(&mut self) -> Result<PlaceId> {
        let entry = BlockId(0);
        let active = self.stack_at(entry, TypeId::BOOL)?;
        let boolean = self.work.bridge.ty(TypeId::BOOL)?;
        let disabled = self.work.bridge.constant(ConstId::FALSE)?;
        let disabled = self
            .builder
            .append_constant(entry, boolean, disabled, None)?;
        self.builder.append_store(entry, active, disabled, None)?;
        let enabled = self.constant(ConstId::TRUE, TypeId::BOOL)?;
        self.builder
            .append_store(self.here()?, active, enabled, None)?;
        Ok(active)
    }

    pub(super) fn run_guarded_cleanup(
        &mut self,
        active: PlaceId,
        run: impl FnOnce(&mut Self) -> Result<()>,
    ) -> Result<()> {
        let enabled = self.builder.append_load(self.here()?, active, None)?;
        let cleanup = self.builder.create_block();
        let done = self.builder.create_block();
        self.conditional(enabled, cleanup, done)?;
        self.block = Some(cleanup);
        let disabled = self.constant(ConstId::FALSE, TypeId::BOOL)?;
        self.builder.append_store(cleanup, active, disabled, None)?;
        run(self)?;
        if self.block.is_some() {
            self.branch(done, Vec::new())?;
        }
        self.block = Some(done);
        Ok(())
    }

    pub(super) fn return_values(&mut self, depth: u8, values: Vec<ValueId>) -> Result<()> {
        let owner = self.ancestor(depth)?;
        self.transfer(Transfer::Return { owner, values })
    }

    pub(super) fn transfer(&mut self, transfer: Transfer) -> Result<()> {
        let context = self.builder.context_value();
        let result = self.emit_transfer(transfer);
        // Sibling paths still see the original lexical binding.
        self.builder.set_context_value(context);
        result
    }

    pub(super) fn unwind_to(
        &mut self,
        mut active: FrameId,
        owner: FrameId,
        transfer: &Transfer,
    ) -> Result<()> {
        while active != owner && self.block.is_some() {
            active = self.with_capture(active, |this, _| {
                this.exit_scope(0, transfer)?;
                this.frame
                    .continuation
                    .or(this.frame.parent)
                    .ok_or(invalid("transfer escaped the procedure"))
            })?;
        }
        Ok(())
    }

    fn emit_transfer(&mut self, transfer: Transfer) -> Result<()> {
        let (owner, depth) = match transfer {
            Transfer::Return { owner, .. } => (owner, 0),
            Transfer::Branch { owner, depth, .. } => (owner, depth),
        };
        self.unwind_to(self.frame_id, owner, &transfer)?;
        if self.block.is_none() {
            return Ok(());
        }
        self.with_capture(owner, |this, _| {
            this.exit_scope(depth, &transfer)?;
            if this.block.is_none() {
                return Ok(());
            }
            let mut values = match transfer {
                Transfer::Branch { target, .. } => return this.branch(target, vec![]),
                Transfer::Return { values, .. } => values,
            };
            if let Some(outputs) = this
                .frame
                .checked
                .modify_slots(this.work.bridge.inputs.pool)
            {
                if values.is_empty() {
                    values.push(this.constant(ConstId::TRUE, TypeId::BOOL)?);
                }
                if values.len() == 1 {
                    values.push(
                        this.raw_constant(TypeId::STRING, ConstantValue::String(Vec::new()))?,
                    );
                }
                // Binder outputs describe the final state after defers. The
                // authored accepted/reason operands already ran at return.
                for slot in outputs {
                    let place = this.local(slot)?;
                    values.push(this.builder.append_load(this.here()?, place, None)?);
                }
            }
            match this.frame.kind {
                FrameKind::Expansion { return_to, .. } => this.branch(return_to, values),
                FrameKind::Procedure(_) => this.terminate(Terminator::Return { values }),
                FrameKind::Insertion => Err(invalid("return owner is an insertion")),
            }
        })
    }

    pub(super) fn loop_transfer(
        &mut self,
        depth: u8,
        is_break: bool,
        selected: LocalStmtId,
    ) -> Result<()> {
        let owner = self.ancestor(depth)?;
        let exit = self
            .frame_at(owner)
            .loops
            .iter()
            .rev()
            .find(|exit| exit.statement == selected)
            .ok_or_else(|| invalid("checked branch destination is not active"))?;
        let target = if is_break {
            exit.break_to
        } else {
            exit.continue_to
                .ok_or_else(|| invalid("continue cannot target a switch"))?
        };
        self.transfer(Transfer::Branch {
            owner,
            depth: exit.cleanup_depth,
            target,
        })
    }

    pub(super) fn remove(&mut self, depth: u8, target: LocalStmtId) -> Result<()> {
        let owner = self.ancestor(depth)?;
        let removal = self
            .frame_at(owner)
            .loops
            .iter()
            .rev()
            .find(|row| row.statement == target)
            .and_then(|row| row.removal)
            .ok_or_else(|| invalid("checked remove has no removable loop"))?;
        let bounds = !self.frame.checks.no_array_bounds_check;
        self.with_capture(owner, |this, _| this.remove_at(removal, bounds))
    }

    pub(super) fn push_context(
        &mut self,
        source: jai_check::ContextSource,
        body: Option<LocalStmtId>,
        owner_depth: u8,
        cycle: Option<CleanupCycle>,
    ) -> Result<()> {
        let context = self.work.bridge.abi_type(AbiType::Context)?;
        // An operand expansion may install bindings in this scope. They must
        // outlive the new binding, just like cleanups preceding the statement.
        let value = match source {
            jai_check::ContextSource::Explicit(expr) => Some(self.expr_as(expr, Some(context))?),
            _ => None,
        };
        let old = self.current_context()?;
        let depth = self.frame.cleanups.len();
        let destination = self.cleanup_destination(owner_depth, cycle)?;
        let scope = destination.scope;
        if owner_depth != 0 {
            self.export_storage(&destination)?;
        }
        let place = match scope {
            Some(scope) => self.scoped_place(scope, context)?,
            None => self.context_slot(context)?,
        };
        if let Some(value) = value {
            self.builder
                .append_store(self.here()?, place, value, None)?;
        } else {
            let inherit = source == jai_check::ContextSource::Inherit;
            self.copy_context(place, context, old, inherit)?;
        }
        let new = self.address(place, context)?;
        if let Some(scope) = scope {
            self.register_context(scope, new, old)?;
            return self.scoped(body);
        }
        let restore = self.install_context(new, old)?;
        if owner_depth != 0 {
            let ContextRestore::Linked(node) = restore else {
                return Err(invalid("missing caller Context chain"));
            };
            let link = self.pointer_slot(BlockId(0), TypeId::PTR_VOID)?;
            self.builder.append_store(self.here()?, link, node, None)?;
            self.with_capture(destination.owner, |this, _| {
                this.frame.cleanups.push(Cleanup::CapturedContext(link));
                Ok(())
            })?;
            return self.scoped(body);
        }
        self.frame.cleanups.push(Cleanup::RestoreContext(restore));
        if let Some(body) = body {
            self.enter_scope();
            self.statement(body)?;
            self.leave_scope(depth)?;
        }
        Ok(())
    }

    pub(super) fn lower_insertion(&mut self, directive: LocalDirectiveId) -> Result<()> {
        let selected =
            self.frame
                .checked
                .insertions
                .last_for(directive)
                .ok_or(LowerError::InvalidInput(
                    "unpublished checked insertion body",
                ))?;
        let mut frame = self.insertion_frame(&selected.body, directive)?;
        // A custom iterator runs the caller's own statements. Use their
        // lines, not the loop header. Edited Code can preserve the lookup
        // anchor while using newly generated bytes; it is not that body.
        if let Some(depth) = selected.for_author {
            let author = self.frame_at(self.ancestor(depth.get() - 1)?);
            if std::ptr::eq(author.ir.source(), frame.ir.source()) {
                frame.trace_line = author.trace_line;
                frame.checks = author.checks;
                if self.builder.debug_enabled() && depth.get() >= 2 {
                    let iterator = self.frame_at(self.ancestor(depth.get() - 2)?);
                    if let Some(scope) = iterator.for_body_scope {
                        frame.debug_scope = Some(scope);
                    }
                }
            }
        }
        if let Some(statements) = frame.ir.statement_splice() {
            // Transfers out of the list unwind the active child normally.
            // Fallthrough keeps its remaining cleanups in source order in the
            // enclosing scope, without a new debug scope or runtime guards.
            let cleanups = self.with_child_frame(frame, |this| {
                for stmt in this.frame.ir.list(statements) {
                    this.statement(stmt)?;
                }
                Ok(std::mem::take(&mut this.frame.cleanups))
            })?;
            self.frame.cleanups.extend(cleanups);
            return Ok(());
        }
        let root = frame.ir.root();
        self.with_child_frame(frame, |this| match root {
            FragmentRoot::Statement(stmt) => this.scoped(Some(stmt)),
            FragmentRoot::Expression(expr) => this.effect(expr),
            _ => Err(invalid("insertion is not executable")),
        })
    }

    fn insertion_frame(
        &mut self,
        checked: &'a CheckedBody,
        directive: LocalDirectiveId,
    ) -> Result<Frame<'a>> {
        let ir = self
            .work
            .bridge
            .inputs
            .facts
            .expansion_fragment(checked.fragment)
            .ok_or(LowerError::InvalidInput(
                "unpublished checked insertion fragment",
            ))?;
        Ok(Frame::new(
            checked,
            ir,
            FrameKind::Insertion,
            self.invocation(
                self.frame.ir.directive(directive).span,
                jai_jir::InlineKind::Insertion,
            ),
            self.builder,
            self.work.bridge.inputs.facts,
        ))
    }

    pub(super) fn insertion_expression<T>(
        &mut self,
        directive: LocalDirectiveId,
        lower: impl FnOnce(&mut Self, LocalExprId) -> Result<T>,
    ) -> Result<T> {
        let selected =
            self.frame
                .checked
                .insertions
                .last_for(directive)
                .ok_or(LowerError::InvalidInput(
                    "unpublished checked insertion expression",
                ))?;
        let frame = self.insertion_frame(&selected.body, directive)?;
        let FragmentRoot::Expression(root) = frame.ir.root() else {
            return Err(invalid("checked insertion has no expression root"));
        };
        self.with_child_frame(frame, |this| lower(this, root))
    }

    pub(super) fn emit_insert_hook(&mut self, hook: InsertHook) -> Result<()> {
        let statement = LocalStmtId::from_u32(hook.body.index);
        if self.frame.checked.fragment == hook.body.fragment {
            return self.hook_statement(statement);
        }
        // Search active lexical ancestors, not a global map of reused node IDs.
        let mut parent = self.frame.parent;
        while let Some(id) = parent {
            let frame = self.suspended[id.index()]
                .as_ref()
                .expect("lexical parent is suspended");
            if frame.checked.fragment == hook.body.fragment {
                return self.with_capture(id, |this, inserted| {
                    let base = this.frame.cleanups.len();
                    this.frame.cleanups.push(Cleanup::Insertion(inserted));
                    let result = this.hook_statement(statement);
                    this.frame.cleanups.remove(base);
                    result
                });
            }
            parent = frame.parent;
        }
        Err(invalid(
            "insertion hook has no active lexical capture frame",
        ))
    }

    fn hook_statement(&mut self, statement: LocalStmtId) -> Result<()> {
        self.with_deferred_bindings(self.deferred_bindings(), |this| {
            this.scoped(Some(statement))
        })
    }
}
