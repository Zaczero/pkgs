//! Emit JIR for checked operations. IR supplies control and evaluation order;
//! checked side tables alone supply operand types and selected bindings.

use jai_base::Inlining;
use jai_check::rules::conversions::Conversion;
use jai_check::{
    ArgSource, AsmBindingSource, Binding, CallTarget, CallableProjection, CheckedBody,
    CheckedControl, CheckedMultiAssignment, CleanupCycle, CompoundOperand, ConversionPlan,
    FacetKey, LocalSlotId, MultiOutput, MultiTarget, PackPlan, Place, PlaceStep, ProcId,
    ProjectedParameter, ResolvedCall,
};
use jai_core::IndexVec;
use jai_intern::{ConstId, ProcSigId, TypeId, TypeView};
use jai_ir::{
    EvalPhase, ExprView, Fragment, FragmentRoot, LocalExprId, LocalStmtId, Operator, StmtView,
};
use jai_jir::{
    BinaryOp, BlockId, Callee, CastKind, CheckKind, CompareOp, DirectCallTarget, ExecutableBodyKey,
    ExecutableInstructionSite, ExecutableStage, FunctionBuilder, MemberProjection, NullCheckSite,
    OverflowMode, PlaceId, SignatureId, Terminator, ValueClass, ValueId,
};
use jai_semantic_model::{ConstantValue, LayoutFieldRole};
use rustc_hash::FxHashMap;

use crate::bridge::{ConstantOperand, FieldWrites};
use crate::certify::{GlobalStorage, Work};
use crate::synthetic::ContextInitializer;
use crate::{AbiType, LowerError, ReadyBody};
type LowerResult<T> = std::result::Result<T, LowerError>;
type Result<T> = std::result::Result<T, Stop>;

/// Lowering a value can end the current path instead of producing an operand.
/// Propagate that outcome past pending calls, conversions and stores, but
/// catch it at control-flow boundaries where another path may still continue.
enum Stop {
    Transferred,
    Error(LowerError),
}

impl From<LowerError> for Stop {
    fn from(error: LowerError) -> Self {
        Self::Error(error)
    }
}

impl From<jai_jir::BuildError> for Stop {
    fn from(error: jai_jir::BuildError) -> Self {
        Self::Error(error.into())
    }
}

fn invalid(reason: &'static str) -> Stop {
    Stop::Error(LowerError::InvalidInput(reason))
}

fn fallthrough<T>(outcome: Result<T>) -> LowerResult<Option<T>> {
    match outcome {
        Ok(value) => Ok(Some(value)),
        Err(Stop::Transferred) => Ok(None),
        Err(Stop::Error(error)) => Err(error),
    }
}

mod assembly;
mod calls;
mod cleanup;
mod context;
mod storage;
use context::{ContextRestore, ContextStorage};
mod compiler;
pub use compiler::{CompilerOperation, ExecutionResource};
mod choice;
mod control;
use choice::OperandValue;
mod debug;
mod expansion;
mod intrinsics;
mod operands;
mod pack;
mod trace;
use pack::Arguments;

// A contextual literal is materialized at its destination. In particular,
// never send a high unsigned bit through an intermediate signed integer.
fn contextual_literal(source: TypeId, target: TypeId, plan: Option<&ConversionPlan>) -> bool {
    let planned =
        || plan.is_some_and(|p| matches!(p.kind, Conversion::Numeric | Conversion::EnumRepr));
    match source {
        TypeId::NULL => true,
        TypeId::UNTYPED_INT => target.is_numeric() || planned(),
        TypeId::UNTYPED_FLOAT => target.is_float() || planned(),
        _ => false,
    }
}

/// A storage access consumes only the projected bytes. A borrow can
/// expose the containing allocation by pointer arithmetic.
#[derive(Clone, Copy)]
enum PlaceUse {
    Access,
    Field(u32),
    Borrow,
    /// Explicit address-taking exposes storage like Borrow, but only computes
    /// an offset until a pointer or descriptor has to be loaded.
    Address,
}

impl PlaceUse {
    fn borrows(self) -> bool {
        matches!(self, Self::Borrow | Self::Address)
    }

    fn before_load(self) -> Self {
        match self {
            Self::Address => Self::Borrow,
            other => other,
        }
    }
}

pub(crate) fn lower(
    work: &mut Work<'_, '_>,
    key: &ExecutableBodyKey,
    ready: ReadyBody<'_>,
    is_ctfe_entry: bool,
) -> LowerResult<(FunctionBuilder, Option<ContextInitializer>)> {
    let signature = work.bridge.signature_id(ready.signature)?;
    let mut builder = work.bridge.function(signature);
    let mut context = None;
    let fragment = ready.fragment;
    fallthrough(emit_body(
        work,
        key,
        ready,
        is_ctfe_entry,
        &mut builder,
        &mut context,
    ))?;
    let body = builder.draft();
    if body.flags.policy.is_no_call() && !body.is_raw_body() {
        return Err(LowerError::InvalidNoCallBody(jai_jir::SourceSpan {
            file: fragment.file(),
            range: fragment.span(),
        }));
    }
    Ok((builder, context))
}

fn emit_body(
    work: &mut Work<'_, '_>,
    key: &ExecutableBodyKey,
    ready: ReadyBody<'_>,
    is_ctfe_entry: bool,
    builder: &mut FunctionBuilder,
    entry_context: &mut Option<ContextInitializer>,
) -> Result<()> {
    builder.set_policy(ready.policy);
    builder.set_runtime(work.stage() == ExecutableStage::Runtime);
    if is_ctfe_entry && let Some(usage) = work.bridge.inputs.facts.ctfe_result_use(ready.body.proc)
    {
        builder.set_ctfe_result_use(usage);
    }
    let facet = FacetKey::Body(ready.body.proc, ready.body.revision);
    let debug = builder
        .is_runtime()
        .then(|| work.bridge.inputs.facts.debug_procedure(facet))
        .flatten();
    builder.set_debug(debug.is_some());
    if let Some(debug) = &debug {
        builder.set_debug_name(debug.name);
        builder.set_debug_definition(jai_jir::DebugSourcePosition::source(
            debug.definition.clone(),
        ));
    } else if !builder.is_runtime()
        && let Some(name) = work
            .bridge
            .inputs
            .facts
            .diagnostic_procedure(ready.body.proc)
    {
        builder.set_debug_name(name);
    }
    let entry = builder.create_block();
    let signature = work.bridge.definition(builder.signature());
    let return_count = signature.returns.len();
    let parameters = signature
        .parameters
        .iter()
        .map(|&ty| builder.add_block_parameter(entry, ty, ValueClass::Runtime))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    if builder.is_runtime() {
        work.flow.begin(facet, &parameters);
    }
    let mut incoming = jai_core::RawBitSet::new();
    let inline = expansion::inline_facts(ready.body);
    let frame = expansion::Frame::new(
        ready.body,
        ready.fragment,
        expansion::FrameKind::Procedure(ready.signature),
        Default::default(),
        builder,
        work.bridge.inputs.facts,
    );
    let mut this = Body {
        work,
        key,
        frame,
        frame_id: expansion::FrameId::ROOT,
        context_storage: None,
        trace_line: None,
        inline,
        repeated: Default::default(),
        pack_payload: None,
        suspended: vec![None],
        builder,
        block: Some(entry),
        incoming: &mut incoming,
    };
    if is_ctfe_entry && this.builder.context_value().is_none() && ready.body.requires_context {
        let context = this.work.bridge.abi_type(AbiType::Context)?;
        let slot = this.stack(context)?;
        *entry_context = ContextInitializer::select(this.work, entry, slot, context)?;
        let init = if let Some(init) = entry_context {
            this.work.context_info = Some(init.member());
            let seed = this.work.bridge.entry_context_seed(context)?;
            let ty = this.work.bridge.ty(context)?;
            this.builder.append_constant(entry, ty, seed, None)?
        } else {
            this.default_value(context)?
        };
        this.builder.append_store(entry, slot, init, None)?;
        let pointer = this.work.bridge.pointer(context)?;
        let address = this.builder.append_address_of(entry, pointer, slot, None)?;
        let restore = this.install_context(address, None)?;
        this.frame.cleanups.push(Cleanup::RestoreContext(restore));
    }
    if let Some(name) = this
        .work
        .bridge
        .trace_procedure(&ready, this.builder.signature())
    {
        this.push_trace_frame(name, ready.signature, ready.order)?;
    }
    if this.inline.exports_context {
        this.allocate_context_storage()?;
    }
    let inputs = this.work.bridge.inputs;
    let projection = inputs.facts.parameter_projection(ready.body.proc);
    // Selected rows already number runtime slots. For a structural signature
    // without such a row, follow the bridge's source positions in order.
    let mut formals = crate::bridge::executable_formals(inputs.pool, ready.signature)
        .enumerate()
        .peekable();
    for (slot, local) in ready.body.locals.iter_enumerated() {
        let Some(position) = local.parameter else {
            continue;
        };
        let index = if let Some(row) = projection {
            let ProjectedParameter::Runtime(index) = row.formal(inputs.pool, position.index())
            else {
                continue;
            };
            index
        } else {
            let Some((index, _)) = formals.next_if(|(_, (source, _))| *source == position.index())
            else {
                continue;
            };
            index as u32
        };
        let value = *parameters
            .get(index as usize)
            .ok_or(LowerError::InvalidInput(
                "checked formal exceeds the executable signature",
            ))?;
        let place = this.local(slot)?;
        this.builder.append_store(entry, place, value, None)?;
        if let Some(debug) = &debug {
            this.debug_parameter(debug, *local, index, place, value)?;
        }
    }
    this.initialize_results()?;
    match ready.fragment.root() {
        FragmentRoot::Statement(stmt) => this.scoped(Some(stmt))?,
        FragmentRoot::Expression(expr) => {
            let values = if return_count == 0 {
                this.with_source_location(ready.fragment.expr_span(expr), |this| {
                    this.effect(expr)
                })?;
                Vec::new()
            } else if return_count > 1 {
                this.with_source_location(ready.fragment.expr_span(expr), |this| {
                    this.multi_call(expr).map(|(values, _)| values)
                })?
            } else {
                let expected = this
                    .work
                    .bridge
                    .inputs
                    .pool
                    .proc_sig(ready.signature)
                    .returns
                    .first()
                    .copied();
                vec![
                    this.with_source_location(ready.fragment.expr_span(expr), |this| {
                        this.expr_as(expr, expected)
                    })?,
                ]
            };
            this.with_source_location(ready.fragment.expr_span(expr), |this| {
                this.return_values(0, values)
            })?;
        },
        _ => {
            return Err(invalid("checked body has no executable IR root"));
        },
    }
    if this.block.is_some() {
        let values = if return_count != 0 && ready.body.modify_signature().is_none() {
            let returns = this
                .work
                .bridge
                .inputs
                .pool
                .proc_sig(ready.signature)
                .returns
                .clone();
            returns
                .into_iter()
                .enumerate()
                .map(|(i, ty)| this.result_value(i, ty))
                .collect::<Result<Vec<_>>>()?
        } else {
            Vec::new()
        };
        let end = ready.fragment.span().end as usize;
        this.with_source_location(
            jai_base::TextRange::new(end.saturating_sub(1), end),
            |this| this.return_values(0, values),
        )?;
    }
    this.finish_registrations()?;
    this.finish_storage()
}

#[derive(Clone, Copy)]
enum CallOperand {
    /// A predicate used as an implicit ifx arm retains its converted operand
    /// even when the callee needs no executable parameter.
    RetainFirst,
    Address(LocalExprId),
    Value((LocalExprId, ValueId)),
}

#[derive(Clone, Copy)]
struct LoopExit {
    statement: LocalStmtId,
    break_to: BlockId,
    continue_to: Option<BlockId>,
    cleanup_depth: usize,
    removal: Option<control::Removal>,
}

#[derive(Clone, Copy)]
struct DeferredStmt {
    // A spliced statement can run in its lexical parent's cleanup stack,
    // but its node IDs and checked facts stay in the originating fragment.
    capture: expansion::FrameId,
    bindings: Option<cleanup::BindingsId>,
    id: LocalStmtId,
    // Exiting a check suppression block can run an outer defer, and an expanded
    // defer can outlive the scope that registered it.
    checks: crate::BodyChecks,
}

#[derive(Clone, Copy)]
enum Cleanup {
    Defer(DeferredStmt),
    ReleaseTemporary(ValueId),
    EvaluatingPack(PackHomes),
    FinishStorage(cleanup::ResourceId),
    // Reserved below every action of a lexical scope. Never shift existing
    // indices: a drain, pack evaluator or loop may already hold a depth.
    Lexical {
        first_group: usize,
        exports: Option<cleanup::ResourceId>,
    },
    CapturedDefer {
        site: cleanup::SiteId,
        active: PlaceId,
    },
    RestoreContext(ContextRestore),
    RestoreTrace(PlaceId, ValueId),
    CapturedContext(PlaceId),
    Drain(jai_jir::StorageScopeId),
    /// A replacement hook resumes the insertion on fallthrough only.
    Insertion(expansion::FrameId),
}

// Fragments can be instantiated more than once. Compare the checked
// instances by identity, not by the contents of their borrowed syntax.
#[derive(Clone, Copy)]
struct Instance<'a>(&'a CheckedBody);

impl PartialEq for Instance<'_> {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self.0, other.0)
    }
}
impl Eq for Instance<'_> {}
impl std::hash::Hash for Instance<'_> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::ptr::hash(self.0, state)
    }
}

// Nested fixed arguments can forward a borrow (a slice or Any) into a
// cleanup before the surrounding variadic array has even been constructed.
// Their compiler-created cells therefore have a separate owner.
#[derive(Clone, Copy)]
struct PackHomes {
    pack: cleanup::ResourceId,
    forwarded: cleanup::ResourceId,
}

#[derive(Clone, Copy)]
enum PackPayload {
    Operand(PackHomes),
    Forwarded(cleanup::ResourceId),
}

impl PackPayload {
    fn forwarded(self) -> cleanup::ResourceId {
        match self {
            Self::Operand(homes) => homes.forwarded,
            Self::Forwarded(id) => id,
        }
    }

    fn homes(self) -> cleanup::ResourceId {
        match self {
            Self::Operand(homes) => homes.pack,
            Self::Forwarded(id) => id,
        }
    }
}

struct Body<'a, 'b, 'i> {
    work: &'a mut Work<'b, 'i>,
    key: &'a ExecutableBodyKey,
    frame: expansion::Frame<'a>,
    frame_id: expansion::FrameId,
    trace_line: Option<PlaceId>,
    // Only bodies that can export a push need an active Context slot at joins.
    context_storage: Option<ContextStorage>,
    inline: expansion::InlineFacts<'a>,
    repeated: cleanup::Repeated,
    pack_payload: Option<PackPayload>,
    suspended: Vec<Option<expansion::Frame<'a>>>,
    builder: &'a mut FunctionBuilder,
    block: Option<BlockId>,
    incoming: &'a mut jai_core::RawBitSet,
}

/// Per-frame lowering indexes not keyed by a checked IR node.
struct BodyFacts {
    retained_asm: jai_core::RawBitSet,
    bodies: FxHashMap<ProcId, FacetKey>,
}

impl BodyFacts {
    fn new(body: &CheckedBody) -> Self {
        let bodies = body
            .demanded_deps
            .iter()
            .filter_map(|&facet| match facet {
                FacetKey::Body(id, _) => Some((id, facet)),
                _ => None,
            })
            .collect();
        let mut retained_asm = jai_core::RawBitSet::new();
        for (_, region) in &body.assemblies {
            for b in region.bindings() {
                if let AsmBindingSource::Local(slot) = b.source {
                    retained_asm.insert(slot.index());
                }
            }
        }
        if body
            .assemblies
            .iter()
            .any(|(_, region)| !region.bindings().is_empty())
        {
            for (_, binding) in &body.bindings {
                if let Binding::Local(slot) = binding.identity() {
                    retained_asm.insert(slot.index());
                }
            }
        }
        Self {
            bodies,
            retained_asm,
        }
    }
}

/// A Boolean load may transport unknown bytes. Its first observation can
/// be the branch itself, after lowering has left the expression scope.
struct Predicate {
    value: ValueId,
    expr: LocalExprId,
}

enum Condition {
    Known(bool),
    Dynamic(Predicate),
}

impl<'a> Body<'a, '_, '_> {
    fn here(&self) -> Result<BlockId> {
        self.block
            .ok_or(invalid("expression lowered after a terminator"))
    }

    fn overflow(&self) -> OverflowMode {
        if self.frame.checks.no_arithmetic_overflow_check {
            OverflowMode::Wrapping
        } else {
            OverflowMode::Checked
        }
    }

    fn alignment(&self, ty: TypeId) -> Result<u32> {
        u32::try_from(self.work.bridge.alignment(ty)?)
            .map_err(|_| invalid("alignment exceeds JIR limits"))
    }

    fn stack(&mut self, ty: TypeId) -> Result<PlaceId> {
        self.stack_at(self.here()?, ty)
    }

    fn stack_at(&mut self, block: BlockId, ty: TypeId) -> Result<PlaceId> {
        let alignment = self.alignment(ty)?;
        let ty = self.work.bridge.ty(ty)?;
        let place = self.builder.add_stack_place(ty, alignment);
        self.builder.append_alloc_stack(block, place, None)?;
        Ok(place)
    }

    fn initialize_results(&mut self) -> Result<()> {
        for slot in self.frame.checked.named_results.iter().flatten().copied() {
            let ty = self.frame.checked.locals[slot].ty;
            let value = self.default_value(ty)?;
            let place = self.local(slot)?;
            self.builder
                .append_store(self.here()?, place, value, None)?;
        }
        Ok(())
    }

    fn result_value(&mut self, i: usize, ty: TypeId) -> Result<ValueId> {
        if let Some(&Some(slot)) = self.frame.checked.named_results.get(i) {
            let place = self.local(slot)?;
            Ok(self.builder.append_load(self.here()?, place, None)?)
        } else {
            self.default_value(ty)
        }
    }

    fn bind_alias(&mut self, slot: LocalSlotId, place: PlaceId) -> Result<()> {
        if let Some(row) = self.frame.outer.get(slot).copied().flatten() {
            return self.with_capture(self.ancestor(row.depth)?, |this, _| {
                this.bind_alias(row.slot, place)
            });
        }
        self.bind_local(slot, place);
        Ok(())
    }

    // A deferred statement can be emitted on several distinct exit paths.
    // Declarations inside it belong to that copy, not a sibling CFG path.
    fn declare_local(&mut self, slot: LocalSlotId) -> Result<PlaceId> {
        if let Some(row) = self.frame.outer.get(slot).copied().flatten() {
            let receiver = self.ancestor(row.depth)?;
            let info = self.frame_at(receiver).checked.locals[row.slot];
            // The first scope hiding an export limits its lifetime. A test
            // on the way there can re-enter the declaration without hiding
            // the name: the receiver then sees the last activation's cell.
            let lifetime = if let Some(remaining) = info.hidden_at {
                let depth = row
                    .depth
                    .checked_sub(remaining.get())
                    .ok_or(invalid("export lifetime exceeds declaration depth"))?;
                self.ancestor(depth)?
            } else {
                receiver
            };
            let mut activation = self.frame_id;
            while activation != lifetime && !self.frame_at(activation).in_while_test {
                activation = self.frame_at(activation).parent.expect("ancestor");
            }
            if info.hidden_at.is_some() || activation != receiver {
                let place = self.binding_storage(info.ty, activation, lifetime)?;
                self.bind_alias(slot, place)?;
                return Ok(place);
            }
            return self.with_capture(receiver, |this, _| this.local(row.slot));
        }
        let ty = self.frame.checked.locals[slot].ty;
        let place = self.local_storage(ty)?;
        self.bind_local(slot, place);
        Ok(place)
    }

    fn local(&mut self, slot: LocalSlotId) -> Result<PlaceId> {
        if let Some(row) = self.frame.outer.get(slot).copied().flatten() {
            return self.outer_local(row.depth, row.slot);
        }
        if let Some(place) = self.bound_local(slot) {
            return self.captured_place(place, self.frame.checked.locals[slot].ty);
        }
        let info = self
            .frame
            .checked
            .locals
            .get(slot)
            .ok_or(LowerError::InvalidInput("unknown checked local slot"))?;
        let place = self.local_storage(info.ty)?;
        self.bind_local(slot, place);
        Ok(place)
    }

    fn run_deferred(&mut self, stmt: DeferredStmt) -> Result<()> {
        self.with_capture(stmt.capture, |this, owner| {
            let outer = std::mem::replace(&mut this.frame.checks, stmt.checks);
            // Names still belong to the registration frame. Its original
            // execution, however, has already finished unwinding.
            let previous = (owner != stmt.capture).then(|| {
                let old = this.frame.continuation.replace(owner);
                (old, std::mem::take(&mut this.frame.cleanups))
            });
            let result =
                this.with_deferred_bindings(stmt.bindings, |this| this.scoped(Some(stmt.id)));
            if let Some((old, cleanups)) = previous {
                this.frame.continuation = old;
                this.frame.cleanups = cleanups;
            }
            this.frame.checks = outer;
            result
        })
    }

    fn scoped(&mut self, statement: Option<LocalStmtId>) -> Result<()> {
        let depth = self.enter_scope();
        if let Some(statement) = statement {
            self.statement(statement)?;
        }
        self.leave_scope(depth)
    }

    fn leave_scope(&mut self, depth: usize) -> Result<()> {
        if self.block.is_some() {
            self.emit_cleanups(depth, None)?;
        }
        // Transfers already emitted their runtime cleanups, but a push
        // scoped to this arm must not become an SSA input to its sibling.
        if self.block.is_none() && self.context_storage.is_none() {
            for action in &self.frame.cleanups[depth..] {
                if let Cleanup::RestoreContext(ContextRestore::Lexical { lexical, .. }) = action {
                    self.builder.set_context_value(*lexical);
                    break;
                }
            }
        }
        self.frame.cleanups.truncate(depth);
        Ok(())
    }

    fn terminate(&mut self, then: Terminator) -> Result<()> {
        let block = self.here()?;
        let mut edge = |target: BlockId| {
            self.incoming.insert(target.0 as usize);
        };
        match &then {
            Terminator::Branch { target, .. } => edge(*target),
            Terminator::ConditionalBranch {
                then_target,
                else_target,
                ..
            } => {
                edge(*then_target);
                edge(*else_target);
            },
            Terminator::HostEffect(jai_jir::HostEffect { resume, .. })
            | Terminator::Suspend { resume, .. } => edge(*resume),
            Terminator::Switch { cases, default, .. } => {
                edge(*default);
                for case in cases {
                    edge(case.target);
                }
            },
            _ => {},
        }
        self.builder.set_terminator(block, then, None)?;
        self.block = None;
        Ok(())
    }

    fn branch(&mut self, target: BlockId, arguments: Vec<ValueId>) -> Result<()> {
        self.terminate(Terminator::Branch { target, arguments })
    }

    fn branch_on(&mut self, condition: Predicate, yes: BlockId, no: BlockId) -> Result<()> {
        self.with_expression_location(condition.expr, |this| {
            this.conditional(condition.value, yes, no)
        })
    }

    fn conditional(&mut self, condition: ValueId, yes: BlockId, no: BlockId) -> Result<()> {
        self.terminate(Terminator::ConditionalBranch {
            condition,
            then_target: yes,
            else_target: no,
            then_arguments: Vec::new(),
            else_arguments: Vec::new(),
        })
    }

    fn emit_cleanups(
        &mut self,
        depth: usize,
        transfer: Option<&expansion::Transfer>,
    ) -> Result<()> {
        // While emitting one exit, an inner cleanup must not run itself again.
        // Restore the compile-time scope stack for sibling CFG paths afterwards.
        let previous_context = self.builder.context_value();
        let mut emitted = Vec::new();
        while self.frame.cleanups.len() > depth && self.block.is_some() {
            let action = self
                .frame
                .cleanups
                .pop()
                .expect("there is a pending cleanup");
            match action {
                Cleanup::Defer(stmt) => self.run_deferred(stmt)?,
                Cleanup::EvaluatingPack(homes) => {
                    self.storage_exit(homes.forwarded)?;
                    self.storage_exit(homes.pack)?;
                },
                Cleanup::FinishStorage(id)
                | Cleanup::Lexical {
                    exports: Some(id), ..
                } => self.storage_exit(id)?,
                Cleanup::Lexical { exports: None, .. } => {},
                Cleanup::ReleaseTemporary(pointer) => {
                    self.builder
                        .append_release_temporary(self.here()?, pointer, None)?
                },
                Cleanup::CapturedDefer { site, active } => {
                    self.run_guarded_cleanup(active, |this| this.run_site(site, None))?
                },
                Cleanup::RestoreTrace(place, value) => {
                    let anchor = self.builder.last_instruction();
                    self.store_trace_slot(place, value, anchor)?;
                },
                Cleanup::RestoreContext(value) => self.restore_context(value)?,
                Cleanup::CapturedContext(link) => self.restore_captured_context(link)?,
                Cleanup::Drain(scope) => self.drain(scope)?,
                Cleanup::Insertion(inserted) => {
                    let transfer =
                        transfer.ok_or(invalid("insertion escaped without a transfer"))?;
                    self.unwind_to(inserted, self.frame_id, transfer)?;
                },
            }
            emitted.push(action);
        }
        // A scope's fallthrough has executed restores; the terminated path
        // must not change the ambient SSA context for siblings.
        if self.block.is_none() {
            self.builder.set_context_value(previous_context);
        }
        self.frame.cleanups.extend(emitted.into_iter().rev());
        Ok(())
    }

    fn return_operands(
        &mut self,
        id: LocalStmtId,
        depth: u8,
        values: jai_ir::List<LocalExprId>,
    ) -> Result<Vec<ValueId>> {
        let ir = self.frame.ir;
        let values = if let Some(plan) = self.frame.checked.return_plans.last_for(id) {
            let owner = self.ancestor(depth)?;
            let mut defaults = plan.defaults.iter().peekable();
            let mut values = vec![None; self.frame_at(owner).checked.named_results.len()];
            for &(position, expr) in &plan.supplied {
                values[position] = Some(self.expr_as(expr, None)?);
            }
            for (i, value) in values.iter_mut().enumerate() {
                if value.is_some() {
                    continue;
                }
                if defaults.peek().is_none_or(|row| row.position != i) {
                    *value = Some(self.with_capture(owner, |this, _| {
                        let slot = this.frame.checked.named_results[i]
                            .ok_or(LowerError::InvalidInput("omitted result has no slot"))?;
                        let place = this.local(slot)?;
                        Ok(this.builder.append_load(this.here()?, place, None)?)
                    })?);
                    continue;
                }
                let row = defaults.next().expect("selected result default");
                let ir = self
                    .work
                    .bridge
                    .inputs
                    .facts
                    .expansion_fragment(row.body.fragment)
                    .ok_or(LowerError::InvalidInput(
                        "unpublished return default signature fragment",
                    ))?;
                let frame = expansion::Frame::new(
                    &row.body,
                    ir,
                    expansion::FrameKind::Insertion,
                    self.invocation(
                        self.frame.ir.stmt_span(id),
                        jai_jir::InlineKind::ResultDefault,
                    ),
                    self.builder,
                    self.work.bridge.inputs.facts,
                );
                *value = Some(self.with_capture(owner, |this, _| {
                    this.with_child_frame(frame, |this| this.expr_as(row.expr, Some(row.ty)))
                })?);
            }
            values
                .into_iter()
                .map(|value| value.expect("all result positions filled"))
                .collect()
        } else {
            ir.list(values)
                .map(|id| self.expr_as(id, None))
                .collect::<Result<Vec<_>>>()?
        };
        Ok(values)
    }

    fn statement(&mut self, id: LocalStmtId) -> Result<()> {
        enum Work {
            Visit(LocalStmtId),
            Arm(LocalStmtId),
            ImplicitReturn(LocalStmtId),
            Else(BlockId, Option<LocalStmtId>),
            Join(Option<BlockId>),
            RestoreLocation,
            RestoreChecks(crate::BodyChecks),
            Leave(usize, Option<jai_jir::DebugScopeId>),
        }
        let ir = self.frame.ir;
        let mut pending = smallvec::SmallVec::<[Work; 12]>::new();
        // Keep debug-only state out of the hot work item.
        let mut locations = Vec::new();
        pending.push(Work::Visit(id));
        while let Some(step) = pending.pop() {
            match step {
                Work::Visit(id) if self.block.is_some() => {
                    match ir.stmt(id) {
                        StmtView::SuppressCheck { check, body } => {
                            pending.push(Work::RestoreChecks(self.frame.checks));
                            self.frame.checks.suppress(check);
                            pending.push(Work::Visit(body));
                        },
                        StmtView::Block { statements } => {
                            let outer = self.builder.debug_scope();
                            if self.frame_id != expansion::FrameId::ROOT
                                || !matches!(ir.root(), FragmentRoot::Statement(root) if root == id)
                            {
                                self.enter_debug_scope(ir.stmt_span(id))?;
                            }
                            pending.push(Work::Leave(self.enter_scope(), outer));
                            if matches!(ir.root(), FragmentRoot::Statement(root) if root == id)
                                && self.frame.checked.return_plans.last_for(id).is_some()
                            {
                                pending.push(Work::ImplicitReturn(id));
                            }
                            pending.extend(ir.list(statements).rev().map(Work::Visit));
                        },
                        StmtView::If(node) if node.phase == EvalPhase::CompileTime => {
                            if node.is_switch {
                                let Some(&CheckedControl::StaticCases(selected)) =
                                    self.frame.checked.controls.last_for(id)
                                else {
                                    return Err(invalid("missing selected compile-time cases"));
                                };
                                let mark = pending.len();
                                pending.extend(
                                    selected
                                        .statements(ir, node.yes.expect("checked switch body"))
                                        .map(Work::Visit),
                                );
                                pending[mark..].reverse();
                                continue;
                            }
                            let Some(&CheckedControl::StaticBranch(selected)) =
                                self.frame.checked.controls.last_for(id)
                            else {
                                return Err(invalid("missing selected compile-time branch"));
                            };
                            if let Some(selected) = selected {
                                if let StmtView::Block { statements } = ir.stmt(selected) {
                                    // Selected #if braces do not own a lexical scope.
                                    pending.extend(ir.list(statements).rev().map(Work::Visit));
                                } else {
                                    pending.push(Work::Visit(selected));
                                }
                            }
                        },
                        StmtView::If(node) if !node.is_switch => {
                            if let Some(before) = self.enter_debug_location(ir.stmt_span(id))? {
                                locations.push(before);
                                pending.push(Work::RestoreLocation);
                            }
                            let condition = node
                                .condition
                                .ok_or(LowerError::InvalidInput("if has no condition"))?;
                            let arm = match fallthrough(self.condition(condition))? {
                                None => continue,
                                Some(Condition::Known(true)) => node.yes,
                                Some(Condition::Known(false)) => node.no,
                                Some(Condition::Dynamic(value)) => {
                                    let no = self.start_branch(value)?;
                                    pending.push(Work::Else(no, node.no));
                                    node.yes
                                },
                            };
                            pending.extend(arm.map(Work::Arm));
                        },
                        _ => {
                            let span = ir.stmt_span(id);
                            let result = self.with_source_location(span, |b| b.statement_one(id));
                            fallthrough(result)?;
                        },
                    }
                },
                Work::ImplicitReturn(id) if self.block.is_some() => {
                    let values = self.return_operands(id, 0, jai_ir::List::EMPTY)?;
                    self.return_values(0, values)?;
                },
                Work::Visit(_) | Work::ImplicitReturn(_) => {},
                Work::Arm(id) => {
                    pending.push(Work::Leave(self.enter_scope(), self.builder.debug_scope()));
                    pending.push(Work::Visit(id));
                },
                Work::Else(no, arm) => {
                    // Finish the yes path (including cleanups) before starting its sibling.
                    pending.push(Work::Join(self.block));
                    self.block = Some(no);
                    pending.extend(arm.map(Work::Arm));
                },
                Work::Join(yes) => {
                    // The condition owns the `if` line. Jumping out of either arm
                    // is not a second evaluation of that condition.
                    let before = self
                        .builder
                        .set_debug_location(jai_jir::DebugLocationOverride::Suppress);
                    let result = self.join_branch(yes);
                    self.builder.set_debug_location(before);
                    result?;
                },
                Work::RestoreLocation => {
                    self.builder
                        .set_debug_location(locations.pop().expect("active if location"));
                },
                Work::RestoreChecks(outer) => self.frame.checks = outer,
                Work::Leave(depth, scope) => {
                    self.leave_scope(depth)?;
                    self.builder.set_debug_scope(scope);
                },
            }
        }
        Ok(())
    }

    #[inline(never)]
    fn statement_one(&mut self, id: LocalStmtId) -> Result<()> {
        if self.block.is_none() {
            return Ok(());
        }
        let ir = self.frame.ir;
        let unsupported = |operation| {
            Stop::Error(LowerError::Unsupported {
                operation,
                span: Some(ir.stmt_span(id)),
            })
        };
        let statement = match ir.stmt(id) {
            StmtView::Using { using } => match ir.using(using).operand {
                jai_ir::UsingOperand::Declaration(decl) => StmtView::Decl { decl },
                jai_ir::UsingOperand::Expr(Some(expr)) => {
                    if let Some(&slot) = self.frame.checked.anonymous_locals.last_for(id) {
                        // Borrow an existing place or spill a computed value once,
                        // here in source order, not at each promoted field use.
                        if self.frame.checked.addressable(expr) {
                            let place = self.place(expr, PlaceUse::Borrow)?;
                            self.borrow_alias(place);
                            self.bind_alias(slot, place)?;
                        } else {
                            let ty = self.checked_type(expr)?;
                            let value = self.expr_as(expr, Some(ty))?;
                            let place = self.declare_local(slot)?;
                            self.builder
                                .append_store(self.here()?, place, value, None)?;
                        }
                    }
                    return Ok(());
                },
                _ => return Ok(()),
            },
            statement => statement,
        };
        match statement {
            StmtView::Assembly(_) => self.assembly(id)?,
            StmtView::Directive { directive }
                if ir.directive(directive).kind == jai_ir::DirectiveKind::Bytes =>
            {
                self.assembly(id)?
            },
            StmtView::Empty => {},
            StmtView::Decl { decl } => {
                let declaration = ir.declaration(decl);
                if declaration.kind == jai_ir::DeclarationKind::Constant
                    && matches!(
                        declaration.initializer,
                        jai_ir::Initializer::Procedure(_) | jai_ir::Initializer::Aggregate(_)
                    )
                {
                    // This is a namespace binding. Calls and references select its body.
                    return Ok(());
                }
                if let Some(plan) = self.frame.checked.multi_declarations.last_for(decl) {
                    return self.multi_assignment(plan, Some(ir.stmt_span(id)));
                }
                let Some(slots) = self.frame.checked.declarations.last_for(decl) else {
                    return Err(unsupported("unselected local declaration"));
                };
                if declaration
                    .targets
                    .iter()
                    .any(|target| !matches!(target, jai_ir::DeclTarget::Bind { .. }))
                {
                    return Err(unsupported("declaration group with assignment targets"));
                }
                self.initialize_locals(slots, ir.stmt_span(id))?;
            },
            StmtView::EmbeddedAggregate { .. } => {
                let Some(&slot) = self.frame.checked.anonymous_locals.last_for(id) else {
                    return Err(unsupported("unselected embedded aggregate"));
                };
                self.initialize_locals(&[slot], ir.stmt_span(id))?;
            },
            StmtView::Expr { values } => {
                for expr in ir.list(values) {
                    self.effect(expr)?;
                }
            },
            StmtView::Return { values, .. } => {
                let depth = self.frame.checked.controls.return_depth(id);
                if let Some(plan) = self.frame.checked.multi_returns.last_for(id) {
                    return self.forward_return(plan, depth);
                }
                let values = self.return_operands(id, depth, values)?;
                self.return_values(depth, values)?;
            },
            StmtView::Defer {
                body: Some(stmt),
                backticks,
            } => {
                let (depth, cycle) = match self.frame.checked.controls.last_for(id) {
                    Some(&CheckedControl::ExpandDefer { depth, cycle }) => (depth, cycle),
                    _ if backticks == 0 => (0, None),
                    _ => return Err(invalid("missing caller defer target")),
                };
                self.defer(stmt, depth, cycle)?;
            },
            StmtView::For(node) => match self.frame.checked.controls.last_for(id) {
                Some(&CheckedControl::For(plan)) => self.for_loop(id, node.body, plan)?,
                Some(CheckedControl::ForExpansion) => {
                    let plan = self
                        .frame
                        .checked
                        .for_expansions
                        .last_for(id)
                        .ok_or_else(|| unsupported("unselected for expansion"))?;
                    self.inline_checked_expansion(calls::ExpansionSite::For(id, plan))?;
                },
                _ => return Err(unsupported("unselected for loop")),
            },
            StmtView::If(node) if node.is_switch => {
                let Some(&CheckedControl::Switch(plan)) = self.frame.checked.controls.last_for(id)
                else {
                    return Err(unsupported("unselected switch"));
                };
                self.switch(plan)?;
            },
            StmtView::While { condition, body } => {
                self.while_loop(id, condition, body)?;
            },
            StmtView::Break { .. } | StmtView::Continue { .. } => {
                let is_break = matches!(ir.stmt(id), StmtView::Break { .. });
                let (depth, target) = match self.frame.checked.controls.last_for(id) {
                    Some(CheckedControl::LoopTransfer { depth, target }) => (*depth, *target),
                    Some(CheckedControl::LoopHook(hook)) => return self.emit_insert_hook(*hook),
                    _ => return Err(invalid("loop control has no checked target")),
                };
                self.loop_transfer(depth, is_break, target)?;
            },
            StmtView::Remove { .. } => match self.frame.checked.controls.last_for(id) {
                Some(CheckedControl::LoopHook(hook)) => return self.emit_insert_hook(*hook),
                Some(CheckedControl::Remove { depth, target }) => self.remove(*depth, *target)?,
                _ => return Err(invalid("remove has no checked target")),
            },
            StmtView::Directive { directive }
                if ir.directive(directive).kind == jai_ir::DirectiveKind::Discard =>
            {
                self.discard(directive)?;
            },
            StmtView::Directive { directive }
                if matches!(
                    ir.directive(directive).kind,
                    jai_ir::DirectiveKind::Insert | jai_ir::DirectiveKind::RunAndInsert
                ) =>
            {
                self.lower_insertion(directive)?;
            },
            StmtView::Directive { directive }
                if matches!(
                    ir.directive(directive).kind,
                    jai_ir::DirectiveKind::Assert
                        | jai_ir::DirectiveKind::Import
                        | jai_ir::DirectiveKind::Load
                        | jai_ir::DirectiveKind::Run
                ) => {},
            StmtView::PushContext { body, .. } => {
                let Some(&CheckedControl::PushContext {
                    source,
                    depth,
                    cycle,
                }) = self.frame.checked.controls.last_for(id)
                else {
                    return Err(invalid("missing checked Context source"));
                };
                self.push_context(source, body, depth, cycle)?;
            },
            _ => return Err(unsupported("checked statement")),
        }
        Ok(())
    }

    /// Evaluate the entire declaration group before storing any destination.
    fn initialize_locals(
        &mut self,
        slots: &[LocalSlotId],
        span: jai_base::TextRange,
    ) -> Result<()> {
        let ir = self.frame.ir;
        let mut values = smallvec::SmallVec::<[_; 1]>::with_capacity(slots.len());
        for &slot in slots {
            let local = self.frame.checked.locals[slot];
            // Compile-time local bindings have no address or runtime
            // store. Each use retains its own checked conversion.
            if !local.mutable {
                continue;
            }
            let value = match local.initializer {
                Some(expr) if matches!(ir.expr(expr), ExprView::Uninitialized) => None,
                Some(expr) => Some(self.expr_as(expr, Some(local.ty))?),
                // A void local has an address but no bytes to initialize.
                None if local.ty == TypeId::VOID => None,
                None => Some(self.default_value(local.ty)?),
            };
            values.push((slot, value));
        }
        for (slot, value) in values {
            let place = self.declare_local(slot)?;
            if let Some(value) = value {
                self.builder
                    .append_store(self.here()?, place, value, None)?;
            } else if self.frame.checked.locals[slot].initializer.is_some() {
                self.builder.mark_explicitly_uninitialized(place)?;
            }
            self.debug_local(slot, place, span)?;
        }
        Ok(())
    }

    fn branch_effect(
        &mut self,
        condition: LocalExprId,
        mut emit: impl FnMut(&mut Self, bool) -> Result<()>,
    ) -> Result<()> {
        let condition = match self.condition(condition)? {
            Condition::Known(taken) => return emit(self, taken),
            Condition::Dynamic(value) => value,
        };
        let no = self.start_branch(condition)?;
        fallthrough(emit(self, true))?;
        let from_yes = self.block;
        self.block = Some(no);
        fallthrough(emit(self, false))?;
        self.join_branch(from_yes)
    }

    /// Start the yes path and return the pending no path.
    fn start_branch(&mut self, condition: Predicate) -> Result<BlockId> {
        self.with_expression_location(condition.expr, |this| this.start_if(condition.value))
    }

    fn start_if(&mut self, condition: ValueId) -> Result<BlockId> {
        let yes = self.builder.create_block();
        let no = self.builder.create_block();
        self.conditional(condition, yes, no)?;
        self.block = Some(yes);
        Ok(no)
    }

    fn join_branch(&mut self, from_yes: Option<BlockId>) -> Result<()> {
        match (from_yes, self.block) {
            (Some(yes), Some(no)) => {
                let merge = self.builder.create_block();
                for block in [yes, no] {
                    self.block = Some(block);
                    self.branch(merge, Vec::new())?;
                }
                self.block = Some(merge);
            },
            (yes, no) => self.block = yes.or(no),
        }
        Ok(())
    }

    fn effect(&mut self, id: LocalExprId) -> Result<()> {
        self.with_expression_location(id, |this| this.emit_effect(id))
    }

    fn discard(&mut self, directive: jai_ir::LocalDirectiveId) -> Result<()> {
        let ir = self.frame.ir;
        let expr = ir
            .list(ir.directive(directive).arguments)
            .next()
            .ok_or(LowerError::InvalidInput("checked discard lacks an operand"))?;
        self.effect(expr)
    }

    fn emit_effect(&mut self, id: LocalExprId) -> Result<()> {
        if let ExprView::Directive { directive } = self.frame.ir.expr(id) {
            match self.frame.ir.directive(directive).kind {
                jai_ir::DirectiveKind::Discard => return self.discard(directive),
                // An insertion checked in effect position need not produce a value.
                jai_ir::DirectiveKind::Insert | jai_ir::DirectiveKind::RunAndInsert => {
                    return self.lower_insertion(directive);
                },
                // A zero-result #run has already executed while checking this body.
                jai_ir::DirectiveKind::Run if self.frame.checked.expr_type(id) == TypeId::VOID => {
                    return Ok(());
                },
                _ => {},
            }
        }
        if self.frame.checked.expr_type(id) == TypeId::VOID
            && let ExprView::If(node) = self.frame.ir.expr(id)
        {
            let emit = |this: &mut Self, take_yes: bool| {
                let arm = if take_yes { node.yes } else { node.no };
                arm.map_or(Ok(()), |arm| this.effect(arm))
            };
            if node.phase == EvalPhase::CompileTime {
                return self
                    .frame
                    .checked
                    .expr_branches
                    .last_for(id)
                    .copied()
                    .flatten()
                    .map_or(Ok(()), |arm| self.effect(arm));
            }
            return self.branch_effect(node.condition, emit);
        }
        if self.frame.checked.expr_type(id) == TypeId::VOID
            && let ExprView::Block { body } = self.frame.ir.expr(id)
        {
            return self.statement(body);
        }
        if self.pointer_assignment(id)? {
            return Ok(());
        }
        let compound = match self.frame.checked.operations.last_for(id) {
            Some(&jai_check::CheckedOperation::Compound(op)) => Some(op),
            _ => None,
        };
        if let Some(call) = self.frame.checked.call(id) {
            if compound.is_some()
                && let ExprView::Binary { lhs, .. } = self.frame.ir.expr(id)
            {
                let place = self.place(lhs, PlaceUse::Access)?;
                let value = self.builder.append_load(self.here()?, place, None)?;
                let result = self.call_with_operand(id, call, Some((lhs, value)))?;
                self.builder
                    .append_store(self.here()?, place, result[0], None)?;
            } else {
                self.call_results(id, call)?;
            }
        } else if let Some(plan) = self.frame.checked.multi_assignments.last_for(id) {
            return self.multi_assignment(plan, None);
        } else if let ExprView::Binary { op, lhs, rhs } = self.frame.ir.expr(id)
            && (compound.is_some() || matches!(op, Operator::Assign | Operator::ColonAssign))
        {
            let destination = self.place(lhs, PlaceUse::Access)?;
            let value = if let Some(op) = compound {
                let old = self.builder.append_load(self.here()?, destination, None)?;
                if matches!(op, Operator::LogicalAnd | Operator::LogicalOr) {
                    self.logical(
                        op,
                        Predicate {
                            value: old,
                            expr: lhs,
                        },
                        rhs,
                    )?
                } else {
                    let op = arithmetic(op).ok_or_else(|| {
                        self.unsupported(id, "invalid checked compound operation")
                    })?;
                    let expected = if op.has_independent_count() {
                        None
                    } else {
                        self.checked_type(lhs).ok()
                    };
                    let new = self.expr_as(rhs, expected)?;
                    if let Ok(clean_ty) = self.checked_type(lhs) {
                        self.emit_binary(clean_ty.default_literal_type(), old, new, op)?
                    } else {
                        let ty = self.builder.place_type(destination)?;
                        self.builder.append_binary(
                            self.here()?,
                            ty,
                            old,
                            new,
                            op,
                            self.overflow(),
                            None,
                        )?
                    }
                }
            } else {
                self.expr_as(rhs, self.checked_type(lhs).ok())?
            };
            self.builder
                .append_store(self.here()?, destination, value, None)?;
        } else {
            self.expr_as(id, None)?;
        }
        Ok(())
    }

    fn multi_assignment(
        &mut self,
        plan: &CheckedMultiAssignment,
        declaration: Option<jai_base::TextRange>,
    ) -> Result<()> {
        enum Destination<'a> {
            Discard,
            Store {
                target: MultiTarget,
                place: PlaceId,
                conversion: &'a ConversionPlan,
            },
            Compound {
                place: PlaceId,
                old: ValueId,
                ty: TypeId,
                op: BinaryOp,
                rhs: &'a CompoundOperand,
            },
        }
        enum Inputs<'a> {
            Broadcast(LocalExprId, OperandValue),
            Call(LocalExprId, Vec<ValueId>, &'a [TypeId]),
            Comptime(LocalExprId, &'a [jai_check::RunResult]),
            Values(&'a [LocalExprId]),
        }

        // Capture every destination first. Take each old value with its own
        // address: a later address computation can mutate earlier storage.
        let mut destinations = smallvec::SmallVec::<[_; 4]>::new();
        for output in plan.outputs.iter() {
            destinations.push(match *output {
                MultiOutput::Discard => Destination::Discard,
                MultiOutput::Store {
                    target,
                    ref conversion,
                } => {
                    let place = match target {
                        MultiTarget::Local(slot) if declaration.is_some() => {
                            self.declare_local(slot)?
                        },
                        MultiTarget::Local(slot) => self.local(slot)?,
                        MultiTarget::Place(expr) => self.place(expr, PlaceUse::Access)?,
                    };
                    Destination::Store {
                        target,
                        place,
                        conversion,
                    }
                },
                MultiOutput::Compound {
                    place,
                    ty,
                    op,
                    ref rhs,
                } => {
                    let place = self.place(place, PlaceUse::Access)?;
                    let old = self.builder.append_load(self.here()?, place, None)?;
                    let op = arithmetic(op)
                        .ok_or_else(|| invalid("invalid checked compound operation"))?;
                    Destination::Compound {
                        place,
                        old,
                        ty,
                        op,
                        rhs,
                    }
                },
            });
        }

        // A producer is evaluated once even when every destination is discarded.
        let inputs = match &plan.source {
            jai_check::MultiSource::Broadcast(expr) => {
                let uses = destinations.iter().filter_map(|dest| match *dest {
                    Destination::Store { conversion, .. }
                    | Destination::Compound {
                        rhs: CompoundOperand::Convert(conversion),
                        ..
                    } => Some(conversion.to),
                    _ => None,
                });
                Inputs::Broadcast(*expr, self.shared_operand(*expr, uses)?)
            },
            jai_check::MultiSource::Call(expr) => {
                let (values, returns) = self.multi_call(*expr)?;
                Inputs::Call(*expr, values, returns)
            },
            jai_check::MultiSource::Comptime { expr, results } => Inputs::Comptime(*expr, results),
            jai_check::MultiSource::Values(expressions) => Inputs::Values(expressions),
        };
        let mut prepared = smallvec::SmallVec::<[_; 4]>::new();
        for (index, destination) in destinations.into_iter().enumerate() {
            let convert = |this: &mut Self, conversion: &ConversionPlan| match &inputs {
                Inputs::Broadcast(expr, input) => {
                    this.project_operand(*expr, *input, conversion.to, Some(conversion))
                },
                Inputs::Call(expr, values, returns) => this.convert(
                    *expr,
                    values[index],
                    returns[index],
                    conversion.to,
                    Some(conversion),
                ),
                Inputs::Comptime(expr, results) => {
                    let result = results[index];
                    let value = this.constant(result.value, result.ty)?;
                    this.convert(*expr, value, result.ty, conversion.to, Some(conversion))
                },
                Inputs::Values(expressions) => {
                    let expr = expressions[index];
                    let input = this.shared_operand(expr, [conversion.to])?;
                    this.project_operand(expr, input, conversion.to, Some(conversion))
                },
            };
            let (place, value, local) = match destination {
                Destination::Discard => {
                    if let Inputs::Values(expressions) = &inputs {
                        self.effect(expressions[index])?;
                        if self.block.is_none() {
                            return Ok(());
                        }
                    }
                    continue;
                },
                Destination::Store {
                    target,
                    place,
                    conversion,
                } => {
                    // A plain positional input was already checked against its
                    // destination; its conversion is recorded on the expression.
                    let value = match &inputs {
                        Inputs::Values(expressions) => {
                            self.expr_as(expressions[index], Some(conversion.to))?
                        },
                        _ => convert(self, conversion)?,
                    };
                    let local = match target {
                        MultiTarget::Local(slot) => Some(slot),
                        MultiTarget::Place(_) => None,
                    };
                    (place, value, local)
                },
                Destination::Compound {
                    place,
                    old,
                    ty,
                    op,
                    rhs,
                } => {
                    let rhs = match rhs {
                        CompoundOperand::Convert(conversion) => convert(self, conversion)?,
                        CompoundOperand::Constant { ty, value } => self.constant(*value, *ty)?,
                    };
                    (place, self.emit_binary(ty, old, rhs, op)?, None)
                },
            };
            if self.block.is_none() {
                return Ok(());
            }
            prepared.push((place, value, local));
        }
        for (place, value, local) in prepared {
            self.builder
                .append_store(self.here()?, place, value, None)?;
            if let (Some(span), Some(slot)) = (declaration, local) {
                self.debug_local(slot, place, span)?;
            }
        }
        Ok(())
    }

    fn multi_call(&mut self, expr: LocalExprId) -> Result<(Vec<ValueId>, &'a [TypeId])> {
        let Some(call) = self.frame.checked.call(expr) else {
            if let ExprView::Directive { directive } = self.frame.ir.expr(expr) {
                return self.insertion_expression(directive, Self::multi_call);
            }
            return Err(invalid("multiple results require a selected call"));
        };
        let returns = self
            .work
            .bridge
            .inputs
            .pool
            .proc_sig(call.signature)
            .returns
            .as_slice();
        Ok((self.call_results(expr, call)?, returns))
    }

    fn forward_return(&mut self, plan: &jai_check::CheckedMultiReturn, depth: u8) -> Result<()> {
        let (mut values, returns) = self.multi_call(plan.call)?;
        if values.len() != plan.conversions.len() {
            return Err(invalid(
                "multi-return call result count disagrees with checked conversions",
            ));
        }
        for ((value, &from), conversion) in
            values.iter_mut().zip(returns).zip(plan.conversions.iter())
        {
            *value = self.convert(plan.call, *value, from, conversion.to, Some(conversion))?;
        }
        self.return_values(depth, values)
    }

    fn checked_type(&self, id: LocalExprId) -> Result<TypeId> {
        let ty = self.frame.checked.expr_type(id);
        if ty == TypeId::ERROR {
            return Err(self.unsupported(id, "unpublished expression type"));
        }
        Ok(ty)
    }

    fn unsupported(&self, id: LocalExprId, operation: &'static str) -> Stop {
        Stop::Error(LowerError::Unsupported {
            operation,
            span: Some(self.frame.ir.expr_span(id)),
        })
    }

    fn bool_constant(&self, value: ValueId) -> Option<bool> {
        self.work
            .bridge
            .boolean(self.builder.value_constant(value)?)
    }

    // Checked bodies are shared. Once the executable stage is known, do not
    // emit graph edges for an inactive arm (it may use stage-only services).
    fn condition(&mut self, id: LocalExprId) -> Result<Condition> {
        if let Some(Binding::ExecutionStage) = self.frame.checked.binding(id) {
            return Ok(Condition::Known(
                self.work.stage() == ExecutableStage::CompileTime,
            ));
        }
        let value = self.expr_as(id, Some(TypeId::BOOL))?;
        // Fold the result, not the evaluation. A stage-specific constant
        // such as `record() && #compile_time` can still have effects.
        if let Some(taken) = self.bool_constant(value) {
            return Ok(Condition::Known(taken));
        }
        Ok(Condition::Dynamic(Predicate { value, expr: id }))
    }

    fn expression_constant(&self, id: LocalExprId) -> Option<ConstId> {
        let value = self.frame.checked.values.last_for(id).copied();
        match self.frame.checked.binding(id) {
            Some(Binding::ExecutionStage) => {
                Some(if self.work.stage() == ExecutableStage::CompileTime {
                    ConstId::TRUE
                } else {
                    ConstId::FALSE
                })
            },
            // A direct procedure value is an executable graph edge, not just a constant.
            Some(Binding::ProcValue(_) | Binding::ForeignProcValue(_)) => None,
            Some(Binding::Const(id) | Binding::EnumVariant { value: id, .. }) => value.or(Some(id)),
            _ => value,
        }
    }

    fn operand_type(&self, id: LocalExprId) -> Result<TypeId> {
        let source = self.checked_type(id)?;
        let constant = if matches!(source, TypeId::UNTYPED_INT | TypeId::UNTYPED_FLOAT) {
            self.expression_constant(id)
        } else {
            None
        };
        Ok(self.literal_type(id, source, constant))
    }

    fn literal_type(&self, id: LocalExprId, source: TypeId, constant: Option<ConstId>) -> TypeId {
        self.frame
            .checked
            .operand_type(self.work.bridge.inputs.pool, id, source, constant)
    }

    fn expr_as(&mut self, id: LocalExprId, expected: Option<TypeId>) -> Result<ValueId> {
        let source = self.checked_type(id)?;
        let conversions = self.frame.checked.conversions_for(id);
        let constant = self.expression_constant(id);
        let actual_ty = self.literal_type(id, source, constant);
        let ambient = conversions.clone().find(|plan| plan.to != source);
        let target = expected
            .or(ambient.map(|plan| plan.to))
            .filter(|&ty| ty != source)
            .map_or(actual_ty, TypeId::default_literal_type);
        if target == TypeId::F64 && self.temporary_single(id, source) {
            return self.with_expression_location(id, |this| this.expression(id, target));
        }
        let plan = choice::conversion_to(conversions, source, target);
        if actual_ty != target
            && let Some(plan) = plan
        {
            match plan.kind {
                Conversion::StaticLiteral(view) => return self.constant(view, target),
                Conversion::Slice => return self.slice_view(id, target, false),
                Conversion::ToBool if constant.is_some() => {
                    if let Some(taken) = self
                        .frame
                        .checked
                        .constant_condition(self.work.bridge.inputs.pool, id)
                    {
                        return self.raw_constant(TypeId::BOOL, ConstantValue::Bool(taken));
                    }
                },
                _ => {},
            }
        }
        if plan.is_some_and(|plan| plan.kind == Conversion::BoxAny)
            && self.frame.checked.addressable(id)
        {
            return self.borrow_any(id, actual_ty);
        }
        if let Some(Conversion::ByteLiteral(byte)) = plan.map(|plan| &plan.kind) {
            return self.byte_literal(*byte, target);
        }
        let value = if let Some(constant) = constant {
            if actual_ty == target || contextual_literal(source, target, plan) {
                return self.constant(constant, target);
            }
            self.constant(constant, actual_ty)?
        } else {
            return self.with_expression_location(id, |this| {
                let value = this.expression(id, actual_ty)?;
                this.convert(id, value, actual_ty, target, plan)
            });
        };
        self.convert(id, value, actual_ty, target, plan)
    }

    fn convert(
        &mut self,
        id: LocalExprId,
        value: ValueId,
        from: TypeId,
        to: TypeId,
        plan: Option<&ConversionPlan>,
    ) -> Result<ValueId> {
        if from == to {
            return Ok(value);
        }
        // The source has completed, including its cleanups. Materialize a
        // contextual number directly, not via a possibly rounded float32.
        // Broadcast inputs share this same evaluation across destinations.
        // A known mixed int/float choice can materialize its untyped arm at
        // the join without an arm plan, just as for a bare literal.
        let source = self.frame.checked.expr_type(id);
        if matches!(source, TypeId::UNTYPED_INT | TypeId::UNTYPED_FLOAT)
            && let Some(literal) = self
                .frame
                .checked
                .numeric_materialization
                .last_for(id)
                .and_then(|row| row.tail)
        {
            if contextual_literal(source, to, plan) {
                return self.constant(literal, to);
            }
            if plan.is_some_and(|p| p.kind == Conversion::ToBool) {
                return self.literal_truth(id, literal);
            }
        }
        let kind = match plan.map(|plan| &plan.kind) {
            Some(Conversion::BoolToNumeric | Conversion::BoolToPointer) => {
                let pool = self.work.bridge.inputs.pool;
                let scalar = |flag| jai_check::rules::const_eval::bool_to_scalar(pool, flag, to);
                let one = self.constant(scalar(true), to)?;
                let zero = self.constant(scalar(false), to)?;
                let ty = self.work.bridge.ty(to)?;
                return Ok(self
                    .builder
                    .append_select(self.here()?, ty, value, one, zero, None)?);
            },
            Some(Conversion::ByteLiteral(byte)) => {
                return self.byte_literal(*byte, to);
            },
            Some(Conversion::Numeric) => CastKind::Numeric,
            Some(Conversion::NumericChecked) => CastKind::Explicit,
            Some(Conversion::Pointer) if to == TypeId::TYPE => {
                self.work.bridge.recovers_descriptor_types = true;
                CastKind::Pointer
            },
            Some(Conversion::Pointer | Conversion::IntToPointer) => CastKind::Pointer,
            Some(Conversion::StringToCString) => {
                return Err(invalid(
                    "C string conversion without a selected storage site",
                ));
            },
            Some(Conversion::EnumRepr | Conversion::VariantRepr) => CastKind::Distinct,
            Some(Conversion::Bitcast) => CastKind::Reinterpret,
            Some(Conversion::StaticLiteral(view)) => return self.constant(*view, to),
            Some(Conversion::Slice) => {
                let port = self.materialize_value(from, value, PlaceUse::Borrow)?;
                return self.slice_from_place(port, from, to);
            },
            Some(Conversion::ToBool) => return self.truth(id, value, from),
            Some(Conversion::UsingAs { path, argument }) => {
                return self.using_as(id, value, from, to, path, *argument);
            },
            Some(Conversion::PointeeValue { argument }) => {
                return self.using_as(id, value, from, to, &[], *argument);
            },
            Some(Conversion::BoxAny) => {
                if self.pack_payload.is_some() {
                    // Keep the original implicit box when a callee copies the
                    // descriptor. Addressable operands already took BorrowAny.
                    let place = self.materialize_value(from, value, PlaceUse::Borrow)?;
                    let address = self.address(place, from)?;
                    return self.any_at(address, from);
                }
                CastKind::BoxAny(self.work.bridge.descriptor(from)?)
            },
            Some(Conversion::NumericUnchecked) => {
                let pool = self.work.bridge.inputs.pool;
                if pool.representation(from).is_float() && pool.representation(to).is_integer() {
                    CastKind::UncheckedFloatToInt
                } else {
                    CastKind::Unchecked
                }
            },
            _ => return Err(self.unsupported(id, "missing checked conversion")),
        };
        let to = self.work.bridge.ty(to)?;
        let result = self
            .builder
            .append_cast(self.here()?, to, value, kind, None)?;
        if self.builder.is_runtime() && matches!(kind, CastKind::BoxAny(_)) {
            self.work
                .flow
                .body
                .boxed(result, self.work.bridge.descriptor_tag(from));
        }
        Ok(result)
    }

    fn expression(&mut self, id: LocalExprId, ty: TypeId) -> Result<ValueId> {
        if matches!(self.frame.checked.place(id), Some(Place::SubscriptCall)) {
            let place = self.place(id, PlaceUse::Access)?;
            return Ok(self.builder.append_load(self.here()?, place, None)?);
        }
        if let Some(call) = self.frame.checked.call(id) {
            let results = self.call_results(id, call)?;
            return match results.as_slice() {
                [value, ..]
                    if matches!(
                        self.frame.checked.operations.last_for(id),
                        Some(jai_check::CheckedOperation::NegateEquality)
                    ) =>
                {
                    let no = self.constant(ConstId::FALSE, TypeId::BOOL)?;
                    let ty = self.work.bridge.ty(TypeId::BOOL)?;
                    Ok(self.builder.append_compare(
                        self.here()?,
                        ty,
                        *value,
                        no,
                        CompareOp::Equal,
                        None,
                    )?)
                },
                [value, ..] => Ok(*value),
                _ => Err(self.unsupported(id, "call used as a single value")),
            };
        }
        match self.frame.checked.binding(id) {
            Some(Binding::ProcValue(proc)) => return self.function_ref(proc, ty),
            Some(Binding::ForeignProcValue(def)) => return self.foreign_ref(def, ty),
            _ => {},
        }
        if let Some(value) = self.checked_operator(id, ty)? {
            return Ok(value);
        }
        if self.frame.checked.addressable(id) {
            if self.direct_marker_address(id, ty)?.is_some() {
                // A by-value copy needs the effects of p, not its address.
                // The JIR null constant at type void has zero bytes.
                return self.raw_constant(ty, ConstantValue::Null);
            }
            let place = self.place(id, PlaceUse::Access)?;
            return Ok(self.builder.append_load(self.here()?, place, None)?);
        }
        match self.frame.ir.expr(id) {
            ExprView::Binary {
                op: op @ (Operator::LogicalAnd | Operator::LogicalOr),
                lhs,
                rhs,
            } => {
                let condition = self.expr_as(lhs, Some(TypeId::BOOL))?;
                self.logical(
                    op,
                    Predicate {
                        value: condition,
                        expr: lhs,
                    },
                    rhs,
                )
            },
            ExprView::Binary { .. } => self.binary_tree(id),
            ExprView::Block { body } => {
                if ty == TypeId::VOID {
                    return Err(self.unsupported(id, "void block used as a value"));
                }
                self.with_block_tail(id, body, |this, last| this.expr_as(last, Some(ty)))
            },
            ExprView::Unary {
                op: Operator::Star,
                value,
            } => {
                let place = self.materialize(value, PlaceUse::Address)?;
                let ty = self.work.bridge.ty(ty)?;
                Ok(self
                    .builder
                    .append_address_of(self.here()?, ty, place, None)?)
            },
            ExprView::Unary {
                op: Operator::Plus,
                value,
            } => self.expr_as(value, Some(ty)),
            ExprView::Unary {
                op: Operator::Bang,
                value,
            } => {
                let value = match self.condition(value)? {
                    Condition::Known(taken) => {
                        return self.raw_constant(TypeId::BOOL, ConstantValue::Bool(!taken));
                    },
                    Condition::Dynamic(predicate) => predicate.value,
                };
                let no = self.constant(ConstId::FALSE, TypeId::BOOL)?;
                let ty = self.work.bridge.ty(TypeId::BOOL)?;
                Ok(self.builder.append_compare(
                    self.here()?,
                    ty,
                    value,
                    no,
                    CompareOp::Equal,
                    None,
                )?)
            },
            ExprView::Unary {
                op: Operator::Minus | Operator::Tilde,
                value,
            } => {
                let minus = matches!(self.frame.ir.expr(id), ExprView::Unary {
                    op: Operator::Minus,
                    ..
                });
                let right = self.expr_as(value, Some(ty))?;
                let left = if minus {
                    // Subtract from negative zero so that negation reverses the sign of ±0.
                    if ty.is_float() {
                        self.raw_constant(
                            ty,
                            ConstantValue::Float(
                                jai_semantic_model::FloatLiteral::from_bit_pattern(
                                    jai_semantic_model::FloatBits::F64((-0.0_f64).to_bits()),
                                ),
                            ),
                        )?
                    } else {
                        self.constant(ConstId::ZERO_I64, ty)?
                    }
                } else {
                    let pool = self.work.bridge.inputs.pool;
                    let bits_ty = match pool.type_view(ty) {
                        TypeView::Nominal(nominal) => self.enum_backing(nominal)?,
                        _ => pool.representation(ty),
                    };
                    let TypeView::Int { signed, bits } = pool.type_view(bits_ty) else {
                        return Err(self.unsupported(id, "bitwise complement of non-integer"));
                    };
                    let mask = if signed {
                        ConstantValue::Integer((-1).into())
                    } else {
                        ConstantValue::Integer((u128::MAX >> (128 - bits)).into())
                    };
                    let left = self.raw_constant(bits_ty, mask)?;
                    let bits_jir = self.work.bridge.ty(bits_ty)?;
                    let operand = if bits_ty != ty {
                        self.builder.append_cast(
                            self.here()?,
                            bits_jir,
                            right,
                            CastKind::Distinct,
                            None,
                        )?
                    } else {
                        right
                    };
                    let result = self.builder.append_binary(
                        self.here()?,
                        bits_jir,
                        left,
                        operand,
                        BinaryOp::Xor,
                        OverflowMode::Wrapping,
                        None,
                    )?;
                    return if bits_ty != ty {
                        let ty_jir = self.work.bridge.ty(ty)?;
                        Ok(self.builder.append_cast(
                            self.here()?,
                            ty_jir,
                            result,
                            CastKind::Distinct,
                            None,
                        )?)
                    } else {
                        Ok(result)
                    };
                };
                let ty = self.work.bridge.ty(ty)?;
                Ok(self.builder.append_binary(
                    self.here()?,
                    ty,
                    left,
                    right,
                    BinaryOp::Sub,
                    self.overflow(),
                    None,
                )?)
            },
            ExprView::Cast { value, .. } => {
                let from = self.operand_type(value)?;
                let plan = self
                    .frame
                    .checked
                    .conversions_for(id)
                    .rev()
                    .find(|plan| plan.to == ty);
                if ty == TypeId::F64
                    && self.temporary_single(value, from)
                    && plan.is_some_and(|plan| {
                        matches!(
                            plan.kind,
                            Conversion::NumericChecked | Conversion::NumericUnchecked
                        )
                    })
                {
                    return self.expr_as(value, Some(ty));
                }
                if plan.is_some_and(|plan| plan.kind == Conversion::Slice) {
                    return self.slice_view(value, ty, false);
                }
                if plan.is_some_and(|plan| plan.kind == Conversion::BoxAny)
                    && self.frame.checked.addressable(value)
                {
                    return self.borrow_any(value, from);
                }
                if plan.is_some_and(|plan| plan.kind == Conversion::EnumRepr)
                    && self.checked_type(value)? == TypeId::UNTYPED_INT
                    && let Some(literal) = self.expression_constant(value)
                {
                    return self.constant(literal, ty);
                }
                // Preserve the operand conversion before reinterpreting it:
                // a u64 fit for high addresses, or a []u8 borrow for strings.
                let expected = (!plan.is_some_and(|plan| {
                    matches!(plan.kind, Conversion::IntToPointer | Conversion::Bitcast)
                }))
                .then_some(from);
                let operand = self.expr_as(value, expected)?;
                if plan.is_some_and(|plan| plan.kind == Conversion::ToBool) {
                    return self.convert(value, operand, from, ty, plan);
                }
                if let Some(literal) = self
                    .frame
                    .checked
                    .numeric_materialization
                    .last_for(id)
                    .and_then(|row| row.tail)
                {
                    return self.constant(literal, ty);
                }
                self.convert(id, operand, from, ty, plan)
            },
            ExprView::Aggregate { .. } | ExprView::BareBrace { .. } => {
                self.aggregate_literal(id, ty)
            },
            ExprView::If(node) => self.choice(id, node, [ty]).map(|[result]| result),
            ExprView::Call { callee, args, .. }
                if self.frame.ir.list(args).len() == 0
                    && matches!(self.frame.ir.expr(callee), ExprView::Directive { directive } if self.frame.ir.directive(directive).kind == jai_ir::DirectiveKind::Location) =>
            {
                self.caller_location(self.frame.ir.expr_span(id), ty)
            },
            ExprView::Directive { directive }
                if matches!(
                    self.frame.ir.directive(directive).kind,
                    jai_ir::DirectiveKind::Location | jai_ir::DirectiveKind::CallerLocation
                ) =>
            {
                self.caller_location(self.frame.ir.expr_span(id), ty)
            },
            ExprView::Directive { directive }
                if matches!(
                    self.frame.ir.directive(directive).kind,
                    jai_ir::DirectiveKind::File | jai_ir::DirectiveKind::Filepath
                ) =>
            {
                let path = self
                    .work
                    .bridge
                    .inputs
                    .facts
                    .source_path(self.frame.ir.file())
                    .ok_or_else(|| self.unsupported(id, "source path is unavailable"))?;
                let path = path.as_os_str().as_encoded_bytes();
                let bytes =
                    if self.frame.ir.directive(directive).kind == jai_ir::DirectiveKind::Filepath {
                        &path[..path
                            .iter()
                            .rposition(|&b| b == std::path::MAIN_SEPARATOR as u8)
                            .map_or(0, |i| i + 1)]
                    } else {
                        path
                    };
                self.raw_constant(ty, ConstantValue::String(bytes.into()))
            },
            ExprView::Directive { directive }
                if self.frame.ir.directive(directive).kind == jai_ir::DirectiveKind::Line =>
            {
                let position = self.source_position(self.frame.ir.expr_span(id).start);
                self.raw_constant(
                    ty,
                    ConstantValue::Integer((u64::from(position.line) + 1).into()),
                )
            },
            ExprView::Directive { directive }
                if matches!(
                    self.frame.ir.directive(directive).kind,
                    jai_ir::DirectiveKind::Insert | jai_ir::DirectiveKind::RunAndInsert
                ) =>
            {
                self.insertion_expression(directive, |this, root| this.expr_as(root, Some(ty)))
            },
            ExprView::Uninitialized => {
                // An explicitly unspecified value has no authored initializer.
                let slot = self.stack(ty)?;
                self.builder.mark_explicitly_uninitialized(slot)?;
                Ok(self.builder.append_load(self.here()?, slot, None)?)
            },
            _ => Err(self.unsupported(id, "checked expression")),
        }
    }

    fn binary_tree(&mut self, root: LocalExprId) -> Result<ValueId> {
        enum Work {
            Visit(LocalExprId),
            Emit(LocalExprId, Operator),
        }
        let mut pending = smallvec::SmallVec::<[Work; 12]>::new();
        let mut results = smallvec::SmallVec::<[ValueId; 12]>::new();
        pending.push(Work::Visit(root));
        while let Some(step) = pending.pop() {
            match step {
                Work::Visit(id) => {
                    if self.frame.checked.values.last_for(id).is_none()
                        && self.frame.checked.call(id).is_none()
                        && self.frame.checked.operations.last_for(id).is_none()
                        && let ExprView::Binary { op, lhs, rhs } = self.frame.ir.expr(id)
                        && (arithmetic(op).is_some() || comparison(op).is_some())
                    {
                        pending.extend([Work::Emit(id, op), Work::Visit(rhs), Work::Visit(lhs)]);
                    } else if id != root {
                        results.push(self.expr_as(id, None)?);
                    } else {
                        return Err(self.unsupported(root, "binary operation"));
                    }
                },
                Work::Emit(id, op) => {
                    let rhs = results.pop().expect("binary rhs lowered");
                    let lhs = results.pop().expect("binary lhs lowered");
                    let source = self.checked_type(id)?;
                    let ty = source.default_literal_type();
                    let jir_ty = self.work.bridge.ty(ty)?;
                    let value = if ty == TypeId::BOOL
                        && let Some(left) = self.bool_constant(lhs)
                        && let Some(right) = self.bool_constant(rhs)
                    {
                        let result = jai_check::rules::const_eval::boolean_binary(op, left, right)
                            .map_err(|_| self.unsupported(id, "checked Boolean operation"))?;
                        self.raw_constant(ty, ConstantValue::Bool(result))?
                    } else if let Some(compare) = comparison(op) {
                        self.with_expression_location(id, |this| {
                            Ok(this.builder.append_compare(
                                this.here()?,
                                jir_ty,
                                lhs,
                                rhs,
                                compare,
                                None,
                            )?)
                        })?
                    } else {
                        let op = arithmetic(op).expect("ordinary checked binary operator");
                        self.with_expression_location(id, |this| {
                            this.emit_binary(ty, lhs, rhs, op)
                        })?
                    };
                    if id != root
                        && let Some(plan) = self
                            .frame
                            .checked
                            .conversions_for(id)
                            .rev()
                            .find(|plan| plan.to != source)
                    {
                        results.push(self.convert(
                            id,
                            value,
                            ty,
                            plan.to.default_literal_type(),
                            Some(plan),
                        )?);
                    } else {
                        results.push(value);
                    }
                },
            }
        }
        Ok(results.pop().expect("binary tree lowered"))
    }

    fn emit_binary(
        &mut self,
        ty: TypeId,
        lhs: ValueId,
        rhs: ValueId,
        op: BinaryOp,
    ) -> Result<ValueId> {
        let jir_ty = self.work.bridge.ty(ty)?;
        if (matches!(op, BinaryOp::And | BinaryOp::Or | BinaryOp::Xor)
            || op.has_independent_count())
            && let TypeView::Nominal(nominal) = self.work.bridge.inputs.pool.type_view(ty)
        {
            let backing = self.enum_backing(nominal)?;
            let backing_jir = self.work.bridge.ty(backing)?;
            let lhs = self.builder.append_cast(
                self.here()?,
                backing_jir,
                lhs,
                CastKind::Distinct,
                None,
            )?;
            // Shift counts already carry their own integer representation.
            let rhs = if op.has_independent_count() {
                rhs
            } else {
                self.builder.append_cast(
                    self.here()?,
                    backing_jir,
                    rhs,
                    CastKind::Distinct,
                    None,
                )?
            };
            let bits = self.builder.append_binary(
                self.here()?,
                backing_jir,
                lhs,
                rhs,
                op,
                OverflowMode::Wrapping,
                None,
            )?;
            return Ok(self.builder.append_cast(
                self.here()?,
                jir_ty,
                bits,
                CastKind::Distinct,
                None,
            )?);
        }
        Ok(self
            .builder
            .append_binary(self.here()?, jir_ty, lhs, rhs, op, self.overflow(), None)?)
    }

    fn aggregate_literal(&mut self, id: LocalExprId, ty: TypeId) -> Result<ValueId> {
        let repr = self.work.bridge.inputs.pool.representation(ty);
        if repr != ty {
            let value = self.aggregate_literal(id, repr)?;
            let target = self.work.bridge.ty(ty)?;
            return Ok(self.builder.append_cast(
                self.here()?,
                target,
                value,
                CastKind::Reinterpret,
                None,
            )?);
        }
        if ty == TypeId::ANY {
            let storage = self
                .work
                .bridge
                .inputs
                .facts
                .abi_type(AbiType::AnyStruct)
                .ok_or_else(|| self.unsupported(id, "missing Any storage type"))?;
            let value = self.aggregate_literal(id, storage)?;
            let target = self.work.bridge.ty(ty)?;
            return Ok(self.builder.append_cast(
                self.here()?,
                target,
                value,
                CastKind::Reinterpret,
                None,
            )?);
        }
        let selected = self
            .frame
            .checked
            .initializers
            .last_for(id)
            .ok_or_else(|| self.unsupported(id, "missing checked initializer positions"))?;
        let storage = self.stack(ty)?;
        match self.work.bridge.inputs.pool.type_view(ty) {
            TypeView::FixedArray { elem, len } => {
                if (selected.len() as u64) < len {
                    let default = self.default_value(ty)?;
                    self.builder
                        .append_store(self.here()?, storage, default, None)?;
                }
                for (path, expr) in selected {
                    let value = self.expr_as(*expr, Some(elem))?;
                    let field = self.initializer_element(storage, path[0], elem)?;
                    self.builder
                        .append_store(self.here()?, field, value, None)?;
                }
            },
            TypeView::String | TypeView::Slice { .. } | TypeView::DynArray { .. } => {
                let default = self.default_value(ty)?;
                self.builder
                    .append_store(self.here()?, storage, default, None)?;
                for (path, expr) in selected {
                    let (field, field_ty) =
                        self.initializer_descriptor_field(id, storage, ty, path[0])?;
                    let value = self.expr_as(*expr, Some(field_ty))?;
                    self.builder
                        .append_store(self.here()?, field, value, None)?;
                }
            },
            TypeView::Nominal(nominal) => {
                let shape = self.work.bridge.inputs.facts.aggregate(nominal).ok_or(
                    LowerError::MissingReadyFacet(FacetKey::AggregateShape(nominal)),
                )?;
                // Shared records and partial writes must start from a single
                // completed seed, never a new seed between explicit stores.
                let preinit_whole = shape.kind == jai_check::AggregateKind::Union
                    || shape.has_placed_fields()
                    || selected.iter().any(|(path, _)| path.len() > 1);
                if preinit_whole {
                    let mut written = FieldWrites::default();
                    for (path, _) in selected {
                        written.insert(path);
                    }
                    let default = self.initializer_base(ty, &written)?;
                    self.builder
                        .append_store(self.here()?, storage, default, None)?;
                    for (_, (path, seed)) in self.frame.checked.payload_defaults.equal_rows(id) {
                        let (place, field_ty) = self.initializer_path(id, storage, ty, path)?;
                        let value = if matches!(
                            self.work.bridge.inputs.pool.const_view(*seed),
                            jai_intern::ConstView::Default(_)
                        ) {
                            self.initializer_base(field_ty, written.subtree(path))?
                        } else {
                            self.constant(*seed, field_ty)?
                        };
                        self.builder
                            .append_store(self.here()?, place, value, None)?;
                    }
                }
                let mut initialized = jai_core::RawBitSet::default();
                for (path, expr) in selected {
                    if !preinit_whole {
                        initialized.insert(path[0] as usize);
                    }
                    let (place, field_ty) = self.initializer_path(id, storage, ty, path)?;
                    let value = self.expr_as(*expr, Some(field_ty))?;
                    self.builder
                        .append_store(self.here()?, place, value, None)?;
                }
                for (index, field) in shape.fields.iter().enumerate().filter(|_| !preinit_whole) {
                    if initialized.contains(index)
                        || (field.default.is_none() && !field.has_implicit_default())
                    {
                        continue;
                    }
                    let value = if let Some(default) = field.default {
                        self.constant(default, field.ty)?
                    } else {
                        self.default_value(field.ty)?
                    };
                    let (field, _) = self.field(storage, ty, index as u32)?;
                    self.builder
                        .append_store(self.here()?, field, value, None)?;
                }
            },
            _ => return Err(self.unsupported(id, "initializer without concrete aggregate storage")),
        }
        Ok(self.builder.append_load(self.here()?, storage, None)?)
    }

    /// A typed join with no incoming edge has no result. Close its block
    /// without inventing a value or demanding the rest of the expression.
    fn resume_value(&mut self, merge: BlockId) -> Result<()> {
        self.block = Some(merge);
        if !self.incoming.contains(merge.0 as usize) {
            self.terminate(Terminator::Unreachable)?;
            return Err(Stop::Transferred);
        }
        Ok(())
    }

    fn logical(&mut self, op: Operator, condition: Predicate, rhs: LocalExprId) -> Result<ValueId> {
        if op == Operator::LogicalAnd {
            self.choose(
                condition,
                TypeId::BOOL,
                |b| b.expr_as(rhs, Some(TypeId::BOOL)),
                |b| b.constant(ConstId::FALSE, TypeId::BOOL),
            )
        } else {
            self.choose(
                condition,
                TypeId::BOOL,
                |b| b.constant(ConstId::TRUE, TypeId::BOOL),
                |b| b.expr_as(rhs, Some(TypeId::BOOL)),
            )
        }
    }

    fn constant(&mut self, value: ConstId, ty: TypeId) -> Result<ValueId> {
        let pool = self.work.bridge.inputs.pool;
        let operand = pool.try_const_view(value);
        // Resolve through the very same place as `*global`. In particular
        // #elsewhere needs its selected library in CTFE and on the target;
        // a static DataPointer by symbol alone cannot carry that binding.
        if let Some(jai_intern::ConstView::GlobalAddress(address)) = operand {
            let (place, source) = self.global_place(address.def)?;
            let mut pointer = self.address(place, source)?;
            if address.addend != 0 {
                let bytes = self.work.bridge.ty(TypeId::PTR_U8)?;
                if self.builder.value_type(pointer) != Some(bytes) {
                    pointer = self.builder.append_cast(
                        self.here()?,
                        bytes,
                        pointer,
                        CastKind::Pointer,
                        None,
                    )?;
                }
                let offset =
                    self.raw_constant(TypeId::S64, ConstantValue::Integer(address.addend.into()))?;
                pointer = self.builder.append_pointer_offset(
                    self.here()?,
                    bytes,
                    pointer,
                    offset,
                    false,
                    None,
                )?;
            }
            let target = self.work.bridge.ty(ty)?;
            if self.builder.value_type(pointer) == Some(target) {
                return Ok(pointer);
            }
            return Ok(self.builder.append_cast(
                self.here()?,
                target,
                pointer,
                CastKind::Pointer,
                None,
            )?);
        }
        if let Some(jai_intern::ConstView::Aggregate(agg)) = operand
            && agg.ty != ty
            && matches!(
                pool.type_view(pool.representation(ty)),
                TypeView::Slice { .. }
            )
            && let TypeView::FixedArray { len, .. } = pool.type_view(agg.ty)
        {
            if len == 0 {
                return self.default_value(ty);
            }
            let array = self.constant(value, agg.ty)?;
            let slot = self.materialize_value(agg.ty, array, PlaceUse::Borrow)?;
            return self.slice_from_place(slot, agg.ty, ty);
        }
        // A decimal may have distinct direct roundings. Lower operands at
        // their selected width just as for typed aggregate fields and globals.
        let repr = pool.representation(ty);
        let id = if repr.is_float() {
            self.work.bridge.typed_constant(repr, value)?
        } else {
            match self.work.bridge.constant_operand(value)? {
                ConstantOperand::Stored(id) => id,
                ConstantOperand::Initializer(requested) => {
                    return self.initializer_ref(requested, ty);
                },
            }
        };
        let ty = self.work.bridge.ty(ty)?;
        Ok(self.builder.append_constant(self.here()?, ty, id, None)?)
    }

    fn byte_literal(&mut self, byte: u8, ty: TypeId) -> Result<ValueId> {
        let pool = self.work.bridge.inputs.pool;
        let value = pool.intern_byte(byte);
        self.constant(value, ty)
    }

    fn raw_constant(&mut self, ty: TypeId, value: ConstantValue) -> Result<ValueId> {
        let id = self.work.bridge.intern_constant(value);
        let ty = self.work.bridge.ty(ty)?;
        Ok(self.builder.append_constant(self.here()?, ty, id, None)?)
    }

    fn default_value(&mut self, ty: TypeId) -> Result<ValueId> {
        self.initializer_base(ty, &FieldWrites::default())
    }

    fn initializer_base(&mut self, ty: TypeId, written: &FieldWrites) -> Result<ValueId> {
        let id = self.work.bridge.initializer_base(ty, written)?;
        let ty = self.work.bridge.ty(ty)?;
        Ok(self.builder.append_constant(self.here()?, ty, id, None)?)
    }

    fn materialize(&mut self, expr: LocalExprId, usage: PlaceUse) -> Result<PlaceId> {
        if self.frame.checked.addressable(expr) {
            return self.place(expr, usage);
        }
        let ty = self.checked_type(expr)?;
        let value = self.expr_as(expr, Some(ty))?;
        self.materialize_value(ty, value, usage)
    }

    fn materialize_value(
        &mut self,
        ty: TypeId,
        value: ValueId,
        usage: PlaceUse,
    ) -> Result<PlaceId> {
        let place = match (self.pack_payload, usage.borrows()) {
            (Some(payload), true) => self.pack_home(payload.homes(), ty)?,
            // A caller defer can retain an element of a temporary fixed array.
            // Give borrowed temporaries the same activation lifetime as locals.
            (None, true) => self.local_storage(ty)?,
            _ => self.stack(ty)?,
        };
        self.builder
            .append_store(self.here()?, place, value, None)?;
        Ok(place)
    }

    // Reading p.* as void (by value or as Any) evaluates p once without
    // accessing a pointee. A marker projected from a typed base still needs
    // the ordinary place checks on that base.
    fn direct_marker_address(&mut self, expr: LocalExprId, ty: TypeId) -> Result<Option<ValueId>> {
        if ty == TypeId::VOID
            && let Some(&Place::Dereference(pointer)) = self.frame.checked.place(expr)
        {
            return self.expr_as(pointer, Some(TypeId::PTR_VOID)).map(Some);
        }
        Ok(None)
    }

    // An Any value erases the type of the original place, not a loaded copy.
    fn borrow_any(&mut self, expr: LocalExprId, ty: TypeId) -> Result<ValueId> {
        let address = if let Some(pointer) = self.direct_marker_address(expr, ty)? {
            pointer
        } else {
            let place = self.place(expr, PlaceUse::Borrow)?;
            let pointer = self.work.bridge.pointer(ty)?;
            self.builder
                .append_address_of(self.here()?, pointer, place, None)?
        };
        self.any_at(address, ty)
    }

    fn any_at(&mut self, address: ValueId, ty: TypeId) -> Result<ValueId> {
        let kind = CastKind::BorrowAny(self.work.bridge.descriptor(ty)?);
        let any = self.work.bridge.ty(TypeId::ANY)?;
        let result = self
            .builder
            .append_cast(self.here()?, any, address, kind, None)?;
        if self.builder.is_runtime() {
            self.work
                .flow
                .body
                .boxed(result, self.work.bridge.descriptor_tag(ty));
        }
        Ok(result)
    }

    fn slice_view(&mut self, expr: LocalExprId, target: TypeId, copied: bool) -> Result<ValueId> {
        // A view of an lvalue borrows its original backing storage. Only an
        // rvalue is materialized; loading and spilling a fixed array here
        // would make writes through the view invisible to the source array.
        let from = self.checked_type(expr)?;
        // A mixed spread copies the elements. A dynamic array contributes
        // only its data and count. Neither keeps this outer spill alive;
        // embedded payloads still need their own homes during evaluation.
        let place = if self.pack_payload.is_some()
            && (copied
                || matches!(
                    self.work.bridge.inputs.pool.type_view(from),
                    TypeView::DynArray { .. }
                ))
            && !self.frame.checked.addressable(expr)
        {
            let value = self.expr_as(expr, Some(from))?;
            let place = self.stack(from)?;
            self.builder
                .append_store(self.here()?, place, value, None)?;
            place
        } else {
            self.materialize(expr, PlaceUse::Borrow)?
        };
        self.slice_from_place(place, from, target)
    }

    fn slice_from_place(&mut self, place: PlaceId, from: TypeId, to: TypeId) -> Result<ValueId> {
        let view_ty = self.work.bridge.ty(to)?;
        if let TypeView::DynArray { elem } = self.work.bridge.inputs.pool.type_view(from) {
            let count_ty = self.work.bridge.ty(TypeId::S64)?;
            let ptr_ty = self.work.bridge.pointer(elem)?;
            let data = self
                .builder
                .append_array_data(self.here()?, ptr_ty, place, None)?;
            let count = self
                .builder
                .append_array_count(self.here()?, count_ty, place, None)?;
            Ok(self.builder.append_array_view_from_data(
                self.here()?,
                view_ty,
                data,
                count,
                None,
            )?)
        } else {
            Ok(self
                .builder
                .append_array_view_from_place(self.here()?, view_ty, place, None)?)
        }
    }

    fn global_place(&mut self, def: jai_check::DefId) -> Result<(PlaceId, TypeId)> {
        let (source, storage) = self.work.global(def)?;
        let alignment = if source == TypeId::VOID {
            1
        } else {
            self.alignment(source)?
        };
        let ty = self.work.bridge.ty(source)?;
        let place = match storage {
            GlobalStorage::Image {
                index,
                symbol,
                alignment: declared,
            } => {
                let declared = declared.map_or(1, std::num::NonZeroU64::get);
                let declared = u32::try_from(declared)
                    .map_err(|_| LowerError::InvalidInput("global alignment exceeds JIR limits"))?;
                self.builder.add_data_image_place(
                    ty,
                    alignment.max(declared),
                    jai_jir::GlobalKey::PreparedNativeRoot { index },
                    symbol,
                )
            },
            GlobalStorage::External { symbol, library } => self
                .builder
                .add_external_place(ty, alignment, symbol, library),
            GlobalStorage::WasmImageDirectory => {
                self.builder.add_wasm_image_directory(ty, alignment)
            },
        };
        Ok((place, source))
    }

    fn place(&mut self, expr: LocalExprId, usage: PlaceUse) -> Result<PlaceId> {
        match self.frame.checked.binding(expr) {
            Some(Binding::Local(slot)) => return self.local(slot),
            Some(Binding::OuterLocal { depth, slot }) => return self.outer_local(depth, slot),
            Some(Binding::Global(def)) => return Ok(self.global_place(def)?.0),
            Some(Binding::Context) => {
                // A whole value or address can expose the descriptor through
                // a copy, a pointer cast, a using binding or a foreign call.
                self.work.observes_context_info = true;
                return self.active_context_place().map(|(place, _)| place);
            },
            _ => {},
        }
        self.with_expression_location(expr, |this| this.projected_place(expr, usage))
    }

    fn projected_place(&mut self, expr: LocalExprId, usage: PlaceUse) -> Result<PlaceId> {
        let ty = self.checked_type(expr)?;
        match self.frame.checked.place(expr) {
            Some(Place::Insertion(directive)) => {
                self.insertion_expression(*directive, |this, id| this.place(id, usage))
            },
            Some(Place::SubscriptCall) => {
                let call = self
                    .frame
                    .checked
                    .call(expr)
                    .ok_or(LowerError::InvalidInput("subscript place lacks a call"))?;
                let results = self.call_results(expr, call)?;
                self.pointer_place(results[0], ty, usage)
            },
            Some(Place::Dereference(pointer)) => {
                let pointer = self.expr_as(*pointer, None)?;
                self.pointer_place(pointer, ty, usage)
            },
            Some(Place::Index { base, index }) => self.indexed_place(*base, *index, ty, usage),
            Some(&Place::ContextProjection { base, member }) => {
                let ty = self.checked_type(base)?;
                let (place, context) = match self.work.bridge.inputs.pool.type_view(ty) {
                    TypeView::Pointer { pointee } => {
                        let pointer = self.expr_as(base, None)?;
                        (self.pointer_place(pointer, pointee, usage)?, pointee)
                    },
                    _ if matches!(self.frame.checked.binding(base), Some(Binding::Context)) => {
                        if let jai_check::ContextMember::ExtStorageField(index) = member {
                            self.work.observe_extension(index);
                        }
                        self.work.observes_context_info |=
                            usage.borrows() || self.work.context_info == Some(member);
                        self.active_context_place()?
                    },
                    _ => (self.materialize(base, usage)?, ty),
                };
                self.context_field(expr, place, context, member)
                    .map(|(place, _)| place)
            },
            Some(Place::Projection { base, path }) => {
                let ty = self.checked_type(*base)?;
                // Projecting a field is not itself a borrow. Fixed-array
                // .data, however, exposes the original inline storage.
                let place = if let PlaceUse::Field(index) = usage
                    && matches!(self.frame.checked.binding(*base), Some(Binding::Context))
                    && matches!(path.as_slice(), [PlaceStep::Field(0)])
                {
                    // The single authored embedding is an ordinary projection.
                    // Reading one field through it observes the same bytes as
                    // the promoted spelling, not a copy of the entire base.
                    let member = jai_check::ContextMember::BaseField(index);
                    self.work.observes_context_info |= self.work.context_info == Some(member);
                    self.active_context_place()?.0
                } else {
                    let usage = self.projection_base_use(ty, path, usage)?;
                    self.materialize(*base, usage)?
                };
                self.project(expr, place, ty, path, usage)
            },
            Some(Place::GlobalProjection { base, ty, path }) => {
                let (place, _) = self.global_place(*base)?;
                self.project(expr, place, *ty, path, usage)
            },
            Some(Place::ConstantProjection { value, ty, path }) => {
                let value = self.constant(*value, *ty)?;
                let base_use = self.projection_base_use(*ty, path, usage)?;
                let place = self.materialize_value(*ty, value, base_use)?;
                self.project(expr, place, *ty, path, usage)
            },
            Some(Place::LocalProjection { base, ty, path, .. }) => {
                let place = if base.depth == 0 {
                    self.local(base.slot)?
                } else {
                    self.outer_local(base.depth, base.slot)?
                };
                self.project(expr, place, *ty, path, usage)
            },
            _ => Err(self.unsupported(expr, "missing checked place")),
        }
    }

    fn projection_base_use(
        &mut self,
        mut ty: TypeId,
        path: &[PlaceStep],
        usage: PlaceUse,
    ) -> Result<PlaceUse> {
        if usage.borrows() {
            return Ok(if path.contains(&PlaceStep::Dereference) {
                usage.before_load()
            } else {
                usage
            });
        }
        let access = match path.first() {
            Some(PlaceStep::Field(index)) => PlaceUse::Field(*index),
            _ => PlaceUse::Access,
        };
        // A fixed array's .data is a borrow of the inline bytes. A promoted
        // field may reach that array by several fields of the same allocation.
        if let Some((PlaceStep::Data, fields)) = path.split_last()
            && (fields.is_empty() || self.pack_payload.is_some())
        {
            let pool = self.work.bridge.inputs.pool;
            for &step in fields {
                let PlaceStep::Field(index) = step else {
                    return Ok(access);
                };
                ty = self
                    .work
                    .bridge
                    .field_projection(pool.representation(ty), index)?
                    .1;
            }
            if matches!(
                pool.type_view(pool.representation(ty)),
                TypeView::FixedArray { .. }
            ) {
                return Ok(PlaceUse::Borrow);
            }
        }
        Ok(access)
    }

    fn project(
        &mut self,
        expr: LocalExprId,
        mut place: PlaceId,
        mut ty: TypeId,
        path: &[PlaceStep],
        usage: PlaceUse,
    ) -> Result<PlaceId> {
        for (i, &step) in path.iter().enumerate() {
            match step {
                PlaceStep::Dereference => {
                    let TypeView::Pointer { pointee } = self.work.bridge.inputs.pool.type_view(ty)
                    else {
                        return Err(self.unsupported(expr, "non-pointer projection"));
                    };
                    let pointer = self.builder.append_load(self.here()?, place, None)?;
                    // Only the last pointer in a promoted path can supply an
                    // address without reading through it.
                    let use_here = if matches!(usage, PlaceUse::Address)
                        && path[i + 1..].contains(&PlaceStep::Dereference)
                    {
                        PlaceUse::Borrow
                    } else {
                        usage
                    };
                    place = self.pointer_place(pointer, pointee, use_here)?;
                    ty = pointee;
                },
                PlaceStep::Field(index) => (place, ty) = self.field(place, ty, index)?,
                other => {
                    let usage = if i + 1 == path.len() {
                        usage
                    } else {
                        PlaceUse::Access
                    };
                    (place, ty) = self.descriptor_field(expr, place, ty, other, usage)?;
                },
            }
        }
        Ok(place)
    }

    fn deref(&mut self, pointer: ValueId, ty: TypeId) -> Result<PlaceId> {
        self.deref_at(pointer, ty, NullCheckSite::Dereference)
    }

    fn deref_at(&mut self, pointer: ValueId, ty: TypeId, site: NullCheckSite) -> Result<PlaceId> {
        self.builder
            .append_check(self.here()?, CheckKind::Null(site), pointer, None)?;
        self.address_place(pointer, ty)
    }

    fn pointer_place(&mut self, pointer: ValueId, ty: TypeId, usage: PlaceUse) -> Result<PlaceId> {
        match usage {
            PlaceUse::Address => self.address_place(pointer, ty),
            _ => self.deref(pointer, ty),
        }
    }

    fn address_place(&mut self, pointer: ValueId, ty: TypeId) -> Result<PlaceId> {
        // Jai pointer types do not carry the alignment of the originating
        // place: *packed.field can be passed as an ordinary *T.
        let alignment = 1;
        let ty = self.work.bridge.ty(ty)?;
        Ok(self
            .builder
            .append_project_dereference(self.here()?, pointer, ty, alignment, None)?)
    }

    fn initializer_path(
        &mut self,
        id: LocalExprId,
        mut place: PlaceId,
        mut ty: TypeId,
        path: &[u32],
    ) -> Result<(PlaceId, TypeId)> {
        let pool = self.work.bridge.inputs.pool;
        for &index in path {
            (place, ty) = match pool.type_view(pool.representation(ty)) {
                TypeView::FixedArray { elem, .. } => {
                    (self.initializer_element(place, index, elem)?, elem)
                },
                TypeView::DynArray { .. } => {
                    self.initializer_descriptor_field(id, place, pool.representation(ty), index)?
                },
                _ => self.field(place, ty, index)?,
            };
        }
        Ok((place, ty))
    }

    fn initializer_descriptor_field(
        &mut self,
        id: LocalExprId,
        storage: PlaceId,
        ty: TypeId,
        ordinal: u32,
    ) -> Result<(PlaceId, TypeId)> {
        let step = crate::bridge::descriptor_step(ordinal)
            .ok_or_else(|| self.unsupported(id, "unknown checked descriptor field"))?;
        self.descriptor_field(id, storage, ty, step, PlaceUse::Access)
    }

    /// Initializer ordinals are checked against the fixed extent at selection.
    fn initializer_element(
        &mut self,
        base: PlaceId,
        ordinal: u32,
        elem: TypeId,
    ) -> Result<PlaceId> {
        let index = self.raw_constant(TypeId::S64, ConstantValue::Integer(ordinal.into()))?;
        self.index(base, index, elem, false)
    }

    fn index(
        &mut self,
        base: PlaceId,
        index: ValueId,
        ty: TypeId,
        bounds: bool,
    ) -> Result<PlaceId> {
        let stride = self.work.bridge.layout(ty)?.size;
        let ty = self.work.bridge.ty(ty)?;
        Ok(self.builder.append_project_index_at(
            self.here()?,
            base,
            index,
            ty,
            stride,
            bounds,
            None,
        )?)
    }

    fn representation_place(
        &mut self,
        mut base: PlaceId,
        mut ty: TypeId,
    ) -> Result<(PlaceId, TypeId)> {
        let pool = self.work.bridge.inputs.pool;
        if matches!(pool.type_view(ty), TypeView::Variant { .. }) {
            let pointer = self.work.bridge.pointer(ty)?;
            let address = self
                .builder
                .append_address_of(self.here()?, pointer, base, None)?;
            ty = pool.representation(ty);
            let pointer = self.work.bridge.pointer(ty)?;
            let address = self.builder.append_cast(
                self.here()?,
                pointer,
                address,
                CastKind::Pointer,
                None,
            )?;
            // Reinterpreting the same place does not access its storage.
            base = self.address_place(address, ty)?;
        }
        Ok((base, ty))
    }

    fn field(&mut self, base: PlaceId, ty: TypeId, index: u32) -> Result<(PlaceId, TypeId)> {
        let (base, ty) = self.representation_place(base, ty)?;
        let (projection, field_ty) = self.work.bridge.field_projection(ty, index)?;
        Ok((
            self.builder
                .append_project_member(self.here()?, base, projection, None)?,
            field_ty,
        ))
    }

    fn descriptor_field(
        &mut self,
        expr: LocalExprId,
        base: PlaceId,
        ty: TypeId,
        step: PlaceStep,
        usage: PlaceUse,
    ) -> Result<(PlaceId, TypeId)> {
        let (base, ty) = self.representation_place(base, ty)?;
        let pool = self.work.bridge.inputs.pool;
        let view = pool.type_view(ty);
        if let TypeView::FixedArray { elem, len } = view {
            let (field_ty, value) = match step {
                PlaceStep::Count => (
                    TypeId::S64,
                    self.raw_constant(TypeId::S64, ConstantValue::Integer(len.into()))?,
                ),
                PlaceStep::Data => {
                    let ptr = pool.intern_type(TypeView::Pointer { pointee: elem });
                    let ty = self.work.bridge.ty(ptr)?;
                    (
                        ptr,
                        self.builder
                            .append_array_data(self.here()?, ty, base, None)?,
                    )
                },
                _ => {
                    return Err(
                        self.unsupported(expr, "fixed array has no selected descriptor field")
                    );
                },
            };
            return Ok((self.materialize_value(field_ty, value, usage)?, field_ty));
        }
        if view == TypeView::Any {
            let target = &self.work.bridge.inputs.target;
            let (field, ty, offset) = match step {
                PlaceStep::AnyType => ("type", self.checked_type(expr)?, 0),
                PlaceStep::AnyValue => ("value_pointer", TypeId::PTR_VOID, target.pointer_size()),
                _ => return Err(self.unsupported(expr, "Any has no selected member")),
            };
            let size = target.pointer_size();
            let jit = self.work.bridge.ty(ty)?;
            let p =
                MemberProjection::new(field, jit, offset).layout(size, LayoutFieldRole::Physical {
                    overlay_group: None,
                });
            return Ok((
                self.builder
                    .append_project_member(self.here()?, base, p, None)?,
                ty,
            ));
        }
        let elem = match view {
            TypeView::String => TypeId::U8,
            TypeView::Slice { elem } | TypeView::DynArray { elem } => elem,
            _ => return Err(self.unsupported(expr, "descriptor field without descriptor storage")),
        };
        let (field, field_ty, offset) = self
            .work
            .bridge
            .descriptor_slot(elem, matches!(view, TypeView::DynArray { .. }), step)?
            .ok_or_else(|| {
                self.unsupported(expr, "field not present in the selected descriptor")
            })?;
        let size = self.work.bridge.layout(field_ty)?.size;
        let lowered_ty = self.work.bridge.ty(field_ty)?;
        let member = MemberProjection::new(field, lowered_ty, offset).layout(
            size,
            LayoutFieldRole::Physical {
                overlay_group: None,
            },
        );
        Ok((
            self.builder
                .append_project_member(self.here()?, base, member, None)?,
            field_ty,
        ))
    }

    fn active_context_place(&mut self) -> Result<(PlaceId, TypeId)> {
        let context = self.work.bridge.abi_type(AbiType::Context)?;
        let incoming = self
            .current_context()?
            .ok_or(LowerError::Build(jai_jir::BuildError::MissingContext))?;
        Ok((self.context_place(context, incoming)?, context))
    }

    fn context_place(&mut self, context: TypeId, incoming: ValueId) -> Result<PlaceId> {
        let alignment = self.alignment(context)?;
        let ty = self.work.bridge.ty(context)?;
        Ok(self
            .builder
            .append_project_dereference(self.here()?, incoming, ty, alignment, None)?)
    }

    fn context_field(
        &mut self,
        expr: LocalExprId,
        base: PlaceId,
        context: TypeId,
        member: jai_check::ContextMemberRef,
    ) -> Result<(PlaceId, TypeId)> {
        if let jai_check::ContextMember::BaseField(index) = member {
            let (base, base_ty) = self.field(base, context, 0)?;
            return self.field(base, base_ty, index);
        }
        let index = self
            .work
            .bridge
            .inputs
            .facts
            .context_field_index(member)
            .ok_or_else(|| self.unsupported(expr, "unpublished Context member storage position"))?;
        self.field(base, context, index)
    }

    fn selected_proc(&self, proc: ProcId) -> LowerResult<FacetKey> {
        if proc == self.frame.checked.proc {
            return Ok(FacetKey::Body(proc, self.frame.checked.revision));
        }
        self.frame
            .facts
            .bodies
            .get(&proc)
            .copied()
            .ok_or(LowerError::InvalidInput(
                "checked callable lacks a selected body revision",
            ))
    }

    fn signature(&mut self, id: ProcSigId) -> Result<SignatureId> {
        let id = self.work.bridge.signature_id(id)?;
        self.work.bridge.register_signature(self.builder, id);
        Ok(id)
    }

    fn instruction_site(&self) -> Result<ExecutableInstructionSite> {
        let instruction = self
            .builder
            .last_instruction()
            .ok_or(LowerError::InvalidInput(
                "missing executable edge instruction",
            ))?;
        Ok(ExecutableInstructionSite::new(
            self.key.clone(),
            instruction,
        ))
    }

    fn function_ref(&mut self, proc: ProcId, ty: TypeId) -> Result<ValueId> {
        let TypeView::Procedure(signature) = self.work.bridge.inputs.pool.type_view(ty) else {
            return Err(invalid("procedure value has no selected procedure type"));
        };
        let signature = self.signature(signature)?;
        let selected = self.work.select(self.selected_proc(proc)?)?;
        let ty = self.work.bridge.ty(ty)?;
        let value = self.builder.append_function_ref(
            self.here()?,
            ty,
            selected.name,
            signature,
            None,
            None,
        )?;
        self.work
            .graph
            .add_function_ref(
                self.instruction_site()?,
                DirectCallTarget::Body(selected.key),
            )
            .map_err(|error| LowerError::Graph(vec![error]))?;
        Ok(value)
    }

    fn call_results(&mut self, expr: LocalExprId, call: &ResolvedCall) -> Result<Vec<ValueId>> {
        self.call_with_operand(expr, call, None)
    }

    fn call_with_operand(
        &mut self,
        expr: LocalExprId,
        call: &ResolvedCall,
        captured: Option<(LocalExprId, ValueId)>,
    ) -> Result<Vec<ValueId>> {
        if let CallTarget::Atomic { representation, op } = call.target {
            return self.special_call(expr, call, |this, values| {
                this.atomic(values, call, representation, op)
            });
        }
        if call.target == CallTarget::Builtin(jai_ir::Builtin::TypeInfo) {
            let &requested = self
                .frame
                .checked
                .builtin_types
                .last_for(expr)
                .ok_or_else(|| self.unsupported(expr, "unselected reflected type"))?;
            let id = self.work.bridge.descriptor(requested)?;
            let ty = self.work.bridge.ty(self.checked_type(expr)?)?;
            return Ok(vec![self.builder.append_constant(
                self.here()?,
                ty,
                id,
                None,
            )?]);
        }
        if call.target == CallTarget::Builtin(jai_ir::Builtin::InitializerOf) {
            let ty = self.checked_type(expr)?;
            let value = if let Some(value) = self.expression_constant(expr) {
                self.constant(value, ty)?
            } else {
                let &requested = self
                    .frame
                    .checked
                    .builtin_types
                    .last_for(expr)
                    .ok_or_else(|| self.unsupported(expr, "unselected initializer type"))?;
                self.initializer_ref(requested, ty)?
            };
            return Ok(vec![value]);
        }
        if let Some(expansion) = self.frame.checked.expansions.last_for(expr) {
            return self
                .inline_checked_expansion(calls::ExpansionSite::Call(expr, call, expansion));
        }
        if let CallTarget::Direct(proc) = call.target
            && self
                .work
                .bridge
                .inputs
                .pool
                .proc_sig(call.signature)
                .flags
                .contains(jai_intern::ProcFlags::COMPILER)
        {
            let Some(selected) = self.work.bridge.inputs.facts.compiler_operation(proc) else {
                return Err(LowerError::UnregisteredCompilerCall {
                    proc,
                    fragment: self.frame.checked.fragment,
                    span: self.frame.ir.expr_span(expr),
                }
                .into());
            };
            if self.work.stage() == ExecutableStage::Runtime
                && matches!(
                    selected,
                    CompilerOperation::WriteString | CompilerOperation::WriteStrings
                )
                && self
                    .work
                    .bridge
                    .inputs
                    .facts
                    .body(self.selected_proc(proc)?)
                    .is_some()
            {
                return Ok(self.ordinary_call(expr, call, captured)?.0);
            }
            return self.with_pack_scope(|this| {
                this.special_call(expr, call, |this, values| {
                    this.compiler_call(expr, call, proc, selected, values)
                })
            });
        }
        if let CallTarget::Intrinsic(def) = call.target
            && let Some(crate::Callable::Foreign(decl)) =
                self.work.bridge.inputs.facts.callable(def)
            && let Some(values) = self.intrinsic(expr, call, &decl.symbol)?
        {
            return Ok(values);
        }
        Ok(self.ordinary_call(expr, call, captured)?.0)
    }

    fn ordinary_call(
        &mut self,
        expr: LocalExprId,
        call: &ResolvedCall,
        captured: Option<(LocalExprId, ValueId)>,
    ) -> Result<(Vec<ValueId>, Option<ValueId>)> {
        self.with_pack_scope(|this| {
            this.emit_ordinary_call(expr, call, captured.map(CallOperand::Value))
        })
    }

    fn emit_ordinary_call(
        &mut self,
        expr: LocalExprId,
        call: &ResolvedCall,
        operand: Option<CallOperand>,
    ) -> Result<(Vec<ValueId>, Option<ValueId>)> {
        let mut edge = None;
        let mut host = None;
        let mut projection = None;
        let mut direct = None;
        let mut discard_status = false;
        let mut needs_pack = call.pack != PackPlan::None;
        // The indirect callee and written arguments run before the Context
        // override. An outward transfer can make the call itself unnecessary:
        // only select its executable body or provider after all operands return.
        let mut values;
        let overrides = self.call_override_args(expr);
        let override_context;
        let pool = self.work.bridge.inputs.pool;
        let callee = match call.target {
            CallTarget::Direct(_)
                if pool
                    .proc_sig(call.signature)
                    .flags
                    .contains(jai_intern::ProcFlags::ENTRY_POINT) =>
            {
                // The hosted bridge takes an explicit *Context and always returns s32.
                override_context = self.call_context(overrides)?;
                let (Some(context), Some(runtime)) =
                    (self.current_context()?, &self.work.runtime_entry)
                else {
                    return Err(LowerError::InvalidEntryCall(jai_jir::SourceSpan {
                        file: self.frame.ir.file(),
                        range: self.frame.ir.expr_span(expr),
                    })
                    .into());
                };
                let signature = self
                    .work
                    .graph
                    .function(&runtime.key)
                    .expect("generated entry was published before selection")
                    .signature;
                self.work.bridge.register_signature(self.builder, signature);
                values = Arguments {
                    slots: vec![Some(context)],
                    mixed: None,
                    retained_from: None,
                };
                discard_status = pool.proc_sig(call.signature).returns.is_empty();
                edge = Some(DirectCallTarget::Body(runtime.key.clone()));
                Callee::Direct {
                    symbol: runtime.name.clone(),
                    signature,
                }
            },
            CallTarget::Direct(proc) => {
                let key = self.selected_proc(proc)?;
                // A direct call through a procedure value already has its
                // projected signature and no source-only argument slots.
                projection = self
                    .work
                    .bridge
                    .inputs
                    .facts
                    .parameter_projection(proc)
                    .filter(|p| p.source == call.signature);
                let signature = projection.map_or(call.signature, |p| p.signature);
                if projection.is_some() && needs_pack {
                    needs_pack = pool.proc_sig(signature).varargs != jai_intern::Varargs::None;
                }
                values = self.written_arguments(expr, call, projection, operand)?;
                override_context = self.call_context(overrides)?;
                let signature = self.signature(signature)?;
                let selected = self.work.direct(key, signature)?;
                direct = Some(key);
                edge = Some(DirectCallTarget::Body(selected.key));
                Callee::Direct {
                    symbol: selected.name,
                    signature,
                }
            },
            CallTarget::Indirect { value, signature } => {
                let value = self.expr_as(value, None)?;
                values = self.written_arguments(expr, call, None, operand)?;
                override_context = self.call_context(overrides)?;
                let signature = self.signature(signature)?;
                Callee::Indirect { value, signature }
            },
            CallTarget::Foreign(def) | CallTarget::Intrinsic(def) => {
                values = self.written_arguments(expr, call, None, operand)?;
                let signature = self.signature(call.signature)?;
                let callee = if self.work.bridge.inputs.facts.runtime_entry_declaration()
                    == Some(def)
                    && let Some(runtime) = &self.work.runtime_entry
                {
                    edge = Some(DirectCallTarget::Body(runtime.key.clone()));
                    Callee::Direct {
                        symbol: runtime.name.clone(),
                        signature,
                    }
                } else {
                    let (selected, provider) = crate::foreign::select(&mut self.work.bridge, def)?;
                    if let Some(adapter) =
                        crate::synthetic::runtime_service(self.work, def, &selected)?
                    {
                        edge = Some(DirectCallTarget::Body(adapter.key));
                    } else {
                        if self.work.stage() == ExecutableStage::CompileTime {
                            host = provider.clone();
                        }
                        edge = Some(
                            provider
                                .as_ref()
                                .map_or(DirectCallTarget::External, |provider| {
                                    DirectCallTarget::foreign(provider)
                                }),
                        );
                    }
                    Callee::Direct {
                        symbol: selected.symbol,
                        signature,
                    }
                };
                override_context = self.call_context(overrides)?;
                callee
            },
            _ => return Err(self.unsupported(expr, "checked builtin or intrinsic call")),
        };
        self.fill_arguments(
            self.frame.ir.expr_span(expr),
            call,
            None,
            operand,
            &mut values,
            (0..call.args.len()).filter(|&i| {
                projection.is_none_or(|p| matches!(p.argument(i), ProjectedParameter::Runtime(_)))
            }),
        )?;
        let first = values.slots.first().copied().flatten();
        if matches!(operand, Some(CallOperand::RetainFirst))
            && projection.is_some_and(|p| matches!(p.argument(0), ProjectedParameter::Captured(_)))
        {
            values.slots[0] = None;
        }
        if needs_pack {
            self.pack_call(expr, call, &mut values)?;
        }
        // Pack insertion and default inputs use source positions. Only now
        // compact the holes left by captures and template bindings.
        let values: Vec<_> = values.slots.into_iter().flatten().collect();
        if let Some(key) = direct
            && self.builder.is_runtime()
        {
            self.work.flow.call(key, &values);
        }
        // A host effect suspends the VM but the call still owns the
        // Context through default evaluation and until the reply resumes it.
        let mut result = if let Some(provider) = host {
            self.foreign_effect(provider, values)?
        } else {
            let inlining = match self.frame.ir.expr(expr) {
                ExprView::Call { inlining, .. } => inlining,
                _ => Inlining::Automatic,
            };
            self.emit_call(expr, callee, values, edge, inlining)?
        };
        if discard_status {
            result.clear();
        }
        if let Some(restore) = override_context {
            self.restore_context(restore)?;
        }
        Ok((result, first))
    }

    fn atomic(
        &mut self,
        values: Arguments,
        call: &ResolvedCall,
        repr: TypeId,
        op: jai_check::AtomicOperation,
    ) -> Result<Vec<ValueId>> {
        use jai_check::AtomicOperation::*;
        let mut args = complete_arguments(values.slots)?;
        let (pointer, values) = args
            .split_first_mut()
            .ok_or(LowerError::InvalidInput("missing atomic address"))?;
        let pool = self.work.bridge.inputs.pool;
        let TypeView::Pointer { pointee: authored } = pool.type_view(call.args[0].conversion.to)
        else {
            return Err(invalid("invalid checked atomic address"));
        };
        let repr_ty = self.work.bridge.ty(repr)?;
        let scalar = pool.type_view(pool.representation(authored));
        let cast = if scalar == TypeView::Bool {
            CastKind::Numeric
        } else {
            CastKind::Distinct
        };
        let block = self.here()?;
        if authored != repr {
            let ptr_ty = self.work.bridge.pointer(repr)?;
            *pointer =
                self.builder
                    .append_cast(block, ptr_ty, *pointer, CastKind::Pointer, None)?;
            for v in values.iter_mut() {
                *v = self.builder.append_cast(block, repr_ty, *v, cast, None)?;
            }
        }
        let place = self.deref(*pointer, repr)?;
        let mut results = Vec::new();
        let mut observed = match (op, &*values) {
            (LoadAcquire, []) => self
                .builder
                .append_atomic_load_acquire(block, repr_ty, place)?,
            (StoreRelease, [value]) => {
                self.builder
                    .append_atomic_store_release(block, place, *value)?;
                return Ok(results);
            },
            (CompareExchange { return_success }, [expected, desired]) => {
                let old = self
                    .builder
                    .append_atomic_cmp_xchg(block, repr_ty, place, *expected, *desired)?;
                if return_success {
                    let bool_ty = self.work.bridge.ty(TypeId::BOOL)?;
                    results.push(self.builder.append_compare(
                        block,
                        bool_ty,
                        old,
                        *expected,
                        CompareOp::Equal,
                        None,
                    )?);
                }
                old
            },
            _ => return Err(invalid("invalid checked atomic operands")),
        };
        if authored != repr {
            let ty = self.work.bridge.ty(authored)?;
            observed = self.builder.append_cast(block, ty, observed, cast, None)?;
        }
        results.push(observed);
        Ok(results)
    }

    fn emit_call(
        &mut self,
        expr: LocalExprId,
        callee: Callee,
        values: Vec<ValueId>,
        edge: Option<DirectCallTarget>,
        inlining: Inlining,
    ) -> Result<Vec<ValueId>> {
        self.trace_callsite(expr)?;
        let (Callee::Direct { signature, .. } | Callee::Indirect { signature, .. }) = &callee;
        // A callback saved by an earlier #run can read Context outside this
        // graph. Its signature is the only available contract.
        let indirect = self.work.stage() == ExecutableStage::CompileTime
            && matches!(callee, Callee::Indirect { .. });
        if (indirect || self.context_storage.is_some())
            && self.work.bridge.definition(*signature).has_context()
        {
            self.work.observes_context_info |= indirect;
            if self.context_storage.is_some() {
                let active = self.current_context()?;
                self.builder.set_context_value(active);
            }
        }
        let result = self.with_expression_location(expr, |this| {
            Ok(this
                .builder
                .append_call(this.here()?, callee, values, None, inlining)?)
        })?;
        if let Some(edge) = edge {
            self.work
                .graph
                .add_direct_call(self.instruction_site()?, edge)
                .map_err(|error| LowerError::Graph(vec![error]))?;
        }
        Ok(result)
    }

    fn address_argument(
        &mut self,
        id: LocalExprId,
        conversion: &ConversionPlan,
    ) -> Result<ValueId> {
        let pointee = self.checked_type(id)?;
        let place = self.materialize(id, PlaceUse::Borrow)?;
        let pointer_ty = self
            .work
            .bridge
            .inputs
            .pool
            .intern_type(TypeView::Pointer { pointee });
        let pointer = self.work.bridge.ty(pointer_ty)?;
        let value = self
            .builder
            .append_address_of(self.here()?, pointer, place, None)?;
        self.convert(id, value, pointer_ty, conversion.to, Some(conversion))
    }

    /// Calls with Context overrides evaluate written operands first. Leave
    /// defaults unfilled until the call's Context has been installed.
    fn written_arguments(
        &mut self,
        expr: LocalExprId,
        call: &ResolvedCall,
        projection: Option<&CallableProjection>,
        operand: Option<CallOperand>,
    ) -> Result<Arguments> {
        let mut values = Arguments::new(call);
        self.fill_arguments(
            self.frame.ir.expr_span(expr),
            call,
            projection,
            operand,
            &mut values,
            call.evaluation_order.iter().map(|&index| index as usize),
        )?;
        Ok(values)
    }

    // Operations without a procedure ABI still own their call-site Context
    // through default evaluation and any suspension of the operation itself.
    fn special_call(
        &mut self,
        expr: LocalExprId,
        call: &ResolvedCall,
        emit: impl FnOnce(&mut Self, Arguments) -> Result<Vec<ValueId>>,
    ) -> Result<Vec<ValueId>> {
        let mut values = self.written_arguments(expr, call, None, None)?;
        let restore = self.call_context(self.call_override_args(expr))?;
        self.fill_arguments(
            self.frame.ir.expr_span(expr),
            call,
            None,
            None,
            &mut values,
            0..call.args.len(),
        )?;
        let result = emit(self, values)?;
        if let Some(restore) = restore {
            self.restore_context(restore)?;
        }
        Ok(result)
    }

    fn fill_arguments(
        &mut self,
        site: jai_base::TextRange,
        call: &ResolvedCall,
        projection: Option<&CallableProjection>,
        operand: Option<CallOperand>,
        args: &mut Arguments,
        mut order: impl Iterator<Item = usize>,
    ) -> Result<()> {
        // Created lazily; every omitted argument shares the same converted
        // storage for a given input, even across a chain of defaults.
        let mut places = Vec::new();
        let outer = self.pack_payload;
        let fixed_end = match call.pack {
            PackPlan::None => call.args.len(),
            PackPlan::Any { start }
            | PackPlan::AnyAt { start, .. }
            | PackPlan::Typed { start, .. }
            | PackPlan::TypedAt { start, .. }
            | PackPlan::C { start } => start as usize,
        };
        let result = order.try_for_each(|index| {
            let dst = args.slots.get(index).ok_or(LowerError::InvalidInput(
                "call argument evaluation order has an invalid slot",
            ))?;
            if dst.is_some() {
                return Ok(());
            }
            self.pack_payload = if index < fixed_end {
                // A fixed argument can forward a caller-created box or a
                // view into a temporary, not just a user-owned lvalue.
                outer.map(|payload| PackPayload::Forwarded(payload.forwarded()))
            } else {
                args.retained_from.map(|(_, homes)| PackPayload::Operand(homes))
            };
            let argument = &call.args[index];
            // Captures are checked at their incoming types and never passed.
            // Only a predicate's caller may need that original converted value.
            match projection.map(|p| p.argument(index)) {
                Some(ProjectedParameter::Template) => return Ok(()),
                Some(ProjectedParameter::Captured(_))
                    if index != 0 || !matches!(operand, Some(CallOperand::RetainFirst)) =>
                {
                    // Preserve work still present on the caller's rematched
                    // expression, not a conversion or pack for the callee.
                    if let ArgSource::Actual(id) = argument.source
                        && self.frame.checked.values.last_for(id).is_none()
                    {
                        self.effect(id)?;
                    }
                    return Ok(());
                },
                _ => {},
            }
            let value = match argument.source {
                ArgSource::Template => return Ok(()),
                ArgSource::Actual(id)
                    if let Some(CallOperand::Value((source, value))) = operand
                        && source == id =>
                {
                    self.convert(
                        id,
                        value,
                        self.checked_type(id)?,
                        argument.conversion.to,
                        Some(&argument.conversion),
                    )?
                },
                ArgSource::Address(id) => self.address_argument(id, &argument.conversion)?,
                ArgSource::Actual(id) if matches!(operand, Some(CallOperand::Address(source)) if source == id) => {
                    self.address_argument(id, &argument.conversion)?
                },
                ArgSource::Actual(id) if argument.conversion.kind == Conversion::Slice => {
                    let copied = argument.spread
                        && args.retained_from.is_some_and(|(start, _)| call.args.len() > start + 1);
                    self.slice_view(id, argument.conversion.to, copied)?
                },
                ArgSource::Actual(id)
                    if argument.conversion.kind == Conversion::BoxAny
                        && self.frame.checked.addressable(id) =>
                {
                    self.borrow_any(id, self.checked_type(id)?)?
                },
                ArgSource::Actual(id) => {
                    let source = self.checked_type(id)?;
                    let constant = self.expression_constant(id);
                    let from = self.literal_type(id, source, constant);
                    if argument.conversion.to == TypeId::F64 && self.temporary_single(id, source) {
                        self.expr_as(id, Some(TypeId::F64))?
                    } else if let Conversion::StaticLiteral(view) = argument.conversion.kind {
                        self.constant(view, argument.conversion.to)?
                    } else if let Some(value) = constant
                        && (from == argument.conversion.to
                            || contextual_literal(
                                source,
                                argument.conversion.to,
                                Some(&argument.conversion),
                            ))
                    {
                        self.constant(value, argument.conversion.to)?
                    } else {
                        let value = self.expr_as(id, Some(from))?;
                        self.convert(
                            id,
                            value,
                            from,
                            argument.conversion.to,
                            Some(&argument.conversion),
                        )?
                    }
                },
                ArgSource::Default(jai_check::ParameterDefault::CallerLocation) => {
                    self.caller_location(site, argument.conversion.to)?
                },
                ArgSource::DefaultProcedure { proc, .. } => self.inline_default(
                    site,
                    proc,
                    argument.conversion.to,
                    &args.slots[..index],
                    &mut places,
                )?,
                ArgSource::DefaultConstant(value) => {
                    self.constant(value, argument.conversion.to)?
                },
                _ => {
                    return Err(Stop::Error(LowerError::Unsupported {
                        operation: "call argument without executable checked default",
                        span: Some(site),
                    }));
                },
            };
            args.slots[index] = Some(value);
            if argument.spread {
                self.capture_spread(call, args, index, value)?;
            }
            Ok(())
        });
        self.pack_payload = outer;
        result
    }

    fn pack_call(
        &mut self,
        expr: LocalExprId,
        call: &ResolvedCall,
        args: &mut Arguments,
    ) -> Result<()> {
        match call.pack {
            PackPlan::None => {},
            PackPlan::C { start } => {
                for slot in &mut args.slots[start as usize..] {
                    let value =
                        slot.ok_or(LowerError::InvalidInput("missing C variadic argument"))?;
                    let source = self.builder.value_type(value).expect("lowered argument");
                    let promoted = self.work.bridge.c_variadic_type(source)?;
                    if promoted != source {
                        *slot = Some(self.builder.append_cast(
                            self.here()?,
                            promoted,
                            value,
                            CastKind::Numeric,
                            None,
                        )?);
                    }
                }
            },
            PackPlan::Typed { start, element } => {
                self.pack(expr, call, args, (start, start as usize), element)?
            },
            PackPlan::Any { start } => {
                self.pack(expr, call, args, (start, start as usize), TypeId::ANY)?
            },
            PackPlan::AnyAt { start, index } => {
                self.pack(expr, call, args, (start, usize::from(index)), TypeId::ANY)?
            },
            PackPlan::TypedAt {
                start,
                index,
                element,
            } => self.pack(expr, call, args, (start, usize::from(index)), element)?,
        }
        Ok(())
    }

    /// Pushes and call overrides own a shallow copy, not an alias of the
    /// caller's Context, even when the operand is the current Context.
    fn context_slot(&mut self, context: TypeId) -> Result<PlaceId> {
        let alignment = self.alignment(context)?;
        let ty = self.work.bridge.ty(context)?;
        let place = self.builder.add_context_copy_place(ty, alignment);
        self.builder.append_alloc_stack(self.here()?, place, None)?;
        Ok(place)
    }

    /// Return the authored argument list only when it has a `,,` suffix.
    fn call_override_args(&self, expr: LocalExprId) -> jai_ir::List<jai_ir::CallArg> {
        if !self.frame.checked.context_overrides.is_empty()
            && let ExprView::Call { args, .. } = self.frame.ir.expr(expr)
            && self
                .frame
                .ir
                .list(args)
                .next_back()
                .is_some_and(|arg| arg.after_context_separator)
        {
            return args;
        }
        jai_ir::List::EMPTY
    }

    fn override_values(
        &self,
        args: jai_ir::List<jai_ir::CallArg>,
    ) -> impl Iterator<Item = LocalExprId> + use<'a> {
        self.frame
            .ir
            .list(args)
            .filter_map(|arg| arg.after_context_separator.then_some(arg.value))
    }

    fn call_context(
        &mut self,
        args: jai_ir::List<jai_ir::CallArg>,
    ) -> Result<Option<ContextRestore>> {
        if args.is_empty() {
            return Ok(None);
        }
        // Evaluate all overrides under the caller before taking the copy.
        // An expression can update another member or install a new binding.
        let context = self.work.bridge.abi_type(AbiType::Context)?;
        let temporary = self.context_slot(context)?;
        let mut overrides = Vec::new();
        for id in self.override_values(args) {
            let member = self
                .frame
                .checked
                .context_overrides
                .last_for(id)
                .copied()
                .ok_or_else(|| self.unsupported(id, "unselected call-site Context override"))?;
            let (field, ty) = self.context_field(id, temporary, context, member)?;
            let value = self.expr_as(id, Some(ty))?;
            overrides.push((field, value));
        }
        let old = self
            .current_context()?
            .ok_or(LowerError::Build(jai_jir::BuildError::MissingContext))?;
        let original = self.context_place(context, old)?;
        let copy = self.builder.append_load(self.here()?, original, None)?;
        self.builder
            .append_store(self.here()?, temporary, copy, None)?;
        for (field, value) in overrides {
            self.builder
                .append_store(self.here()?, field, value, None)?;
        }
        let pointer = self.work.bridge.pointer(context)?;
        let new = self
            .builder
            .append_address_of(self.here()?, pointer, temporary, None)?;
        self.install_context(new, Some(old)).map(Some)
    }

    fn pack(
        &mut self,
        expr: LocalExprId,
        call: &ResolvedCall,
        args: &mut Arguments,
        (start, index): (u32, usize),
        elem: TypeId,
    ) -> Result<()> {
        let values = &mut args.slots;
        let start = start as usize;
        if index > start || start > values.len() {
            return Err(self.unsupported(expr, "variadic start exceeds selected arguments"));
        }
        if let Some(pack) = &args.mixed {
            let view = self.mixed_view(pack, &values[start..])?;
            values.truncate(start);
            values.insert(index, Some(view));
            return Ok(());
        }
        if call.args[start..].iter().any(|arg| arg.spread) {
            if values.len() == start + 1 && call.args[start].spread {
                let view = values.pop().expect("spread view");
                values.insert(index, view);
                return Ok(());
            }
            return Err(invalid("missing mixed variadic argument capture"));
        }
        let items = values.split_off(start);
        let pool = self.work.bridge.inputs.pool;
        let storage = pool.intern_type(TypeView::FixedArray {
            elem,
            len: items.len() as u64,
        });
        let view = pool.intern_type(TypeView::Slice { elem });
        let place = if let Some((_, homes)) = args.retained_from
            && !items.is_empty()
        {
            self.pack_home(homes.pack, storage)?
        } else {
            self.stack(storage)?
        };
        let items = complete_arguments(items)?;
        for (i, &value) in items.iter().enumerate() {
            let index = self.raw_constant(TypeId::S64, ConstantValue::Integer(i.into()))?;
            let dest = self.index(place, index, elem, false)?;
            self.builder.append_store(self.here()?, dest, value, None)?;
        }
        let view = self.work.bridge.ty(view)?;
        let value = self
            .builder
            .append_array_view_from_place(self.here()?, view, place, None)?;
        if self.builder.is_runtime() && elem == TypeId::ANY {
            self.work.flow.body.pack(value, &items);
        }
        values.insert(index, Some(value));
        Ok(())
    }
}

fn complete_arguments(values: Vec<Option<ValueId>>) -> LowerResult<Vec<ValueId>> {
    values
        .into_iter()
        .map(|value| {
            value.ok_or(LowerError::InvalidInput(
                "evaluated call argument is missing",
            ))
        })
        .collect()
}

fn arithmetic(op: Operator) -> Option<BinaryOp> {
    Some(match op {
        Operator::Plus => BinaryOp::Add,
        Operator::Minus => BinaryOp::Sub,
        Operator::Star => BinaryOp::Mul,
        Operator::Slash => BinaryOp::Div,
        Operator::Modulo => BinaryOp::Rem,
        Operator::Ampersand => BinaryOp::And,
        Operator::Pipe => BinaryOp::Or,
        Operator::Caret => BinaryOp::Xor,
        Operator::ShiftLeft => BinaryOp::Shl,
        Operator::ShiftRight => BinaryOp::Shr,
        Operator::RotateLeft => BinaryOp::Rotl,
        Operator::RotateRight => BinaryOp::Rotr,
        _ => return None,
    })
}

fn comparison(op: Operator) -> Option<CompareOp> {
    Some(match op {
        Operator::Equal => CompareOp::Equal,
        Operator::NotEqual => CompareOp::NotEqual,
        Operator::Less => CompareOp::Less,
        Operator::LessEqual => CompareOp::LessEqual,
        Operator::Greater => CompareOp::Greater,
        Operator::GreaterEqual => CompareOp::GreaterEqual,
        _ => return None,
    })
}
