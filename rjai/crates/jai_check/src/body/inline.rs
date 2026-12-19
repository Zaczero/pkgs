//! Lexical environments for inlined expansion and insertion checking.
//! Ancestors are borrowed, not copied. Escaping declarations reserve slots in
//! an append log and publish only after the nested product checks successfully.

use jai_ir::{DirectiveInsertOptionKind, InsertHooks};

use super::calls::EntryPass;
use super::*;

#[derive(Clone, Copy)]
pub(super) struct FrameView<'a, 'd> {
    pub draft: &'d BodyDraft,
    arguments: Option<&'d calls::OperandInvocations>,
    pub fragment: FragmentId,
    pub procedure: Option<BodyInput<'a>>,
    syntax: jai_intern::SyntaxContextId,
    text_splice: bool,
    for_names: Option<(SymId, SymId)>,
    pub control: &'d LoopScope,
    lexical_parent: Option<(u8, ScopedNames<'d>)>,
    lexical_capture: Option<u8>,
    pub(super) has_donor: bool,
}

/// Indices keep the selected place in its issuing draft while lookup probes
/// imports or admits a reached procedure. Both can require mutable access.
pub(super) struct LocalLayer {
    pub frame: u8,
    pub block: Option<LocalStmtId>,
    pub imports: Option<ScopeId>,
    source: LevelNames,
}

#[derive(Clone, Copy)]
enum LevelNames {
    Draft { index: Option<usize>, start: usize },
    Graft(LocalExprId, usize),
    Caller(u8, SymId, usize),
}

impl ScopedNames<'_> {
    /// A synthetic root continues its receiving level, but braces in the
    /// generated source still own a new one.
    pub(super) fn splice(self) -> Option<LocalImportLayer> {
        if self.start == 0 {
            self.draft.splice
        } else {
            None
        }
    }

    pub(super) fn own_imports(self) -> Option<ScopeId> {
        self.imports
            .filter(|id| Some(*id) != self.enclosing().and_then(|(_, parent)| parent.imports))
    }

    /// A revision with no new imports retains the receiver's same-level view.
    pub(super) fn level_imports(self) -> Option<ScopeId> {
        self.own_imports().or_else(|| match self.splice()? {
            LocalImportLayer::Extend(view) => Some(view),
            LocalImportLayer::Child(_) => None,
        })
    }
}

impl BodyChecker<'_, '_> {
    pub(super) fn layer_draft(&self, layer: &LocalLayer) -> &BodyDraft {
        if layer.frame == 0 {
            self.draft
        } else {
            self.frames[self.frames.len() - usize::from(layer.frame)].draft
        }
    }

    pub(super) fn live_promotion(&self, layer: &LocalLayer, binding: &LocalName) -> bool {
        if let LocalName::Captured { depth, index } = *binding {
            // A captured projection keeps its original rank as well as its place.
            return layer
                .frame
                .checked_add(depth)
                .and_then(|d| self.ancestor(d))
                .is_some_and(|frame| frame.draft.binding_at(index).is_promoted());
        }
        binding.is_promoted()
    }

    pub(super) fn graft(
        &self,
        name: SymId,
        node: Option<LocalExprId>,
    ) -> Option<&[code::GraftLevel]> {
        let grafts = self.draft.grafts.as_ref()?;
        if self
            .draft
            .visible
            .get(&name)
            .is_some_and(|&i| i >= grafts.capture_end)
        {
            return None;
        }
        grafts.names.get(&node?).map(Vec::as_slice)
    }

    pub(super) fn layers(
        &self,
        name: SymId,
        node: Option<LocalExprId>,
    ) -> SmallVec<[LocalLayer; 4]> {
        if let Some(id) = node
            && let Some(levels) = self.graft(name, node)
        {
            return levels
                .iter()
                .enumerate()
                .map(|(i, level)| LocalLayer {
                    frame: 0,
                    block: None,
                    imports: level.imports,
                    source: LevelNames::Graft(id, i),
                })
                .collect();
        }
        // A definition borrows its declaring block; scope() and text splices
        // borrow the insertion environment. Anchored and targeted Code already
        // materialized the donor, so don't append the caller as another peer.
        self.draft_layers(name, self.lookup_names(0))
    }

    fn borrows_lookup_parent(&self) -> bool {
        self.lexical_parent.is_some()
            && (matches!(self.control.parent, LoopParent::Definition { .. })
                || matches!(
                    self.world.hygiene(self.fragment.context()),
                    HygieneFrame::Insert {
                        destination: InsertDestination::Insertion,
                        ..
                    }
                ))
    }

    /// An escape selects one activation, not all intervening expansions.
    /// Rank that caller's live imports against its own blocks. Deferred
    /// exports still belong to probe_local, ahead of any imported spelling.
    pub(super) fn lookup_layers(
        &self,
        name: SymId,
        ticks: u8,
        node: Option<LocalExprId>,
    ) -> SmallVec<[LocalLayer; 4]> {
        if ticks == 0 {
            return self.layers(name, node);
        }
        let name = self.for_binding_name(name);
        let Some(depth) = self.lookup_escape_depth(ticks, node) else {
            return SmallVec::new();
        };
        if self.pending_export(depth, name).is_some() {
            return SmallVec::new();
        }
        self.draft_layers(name, self.lookup_names(depth))
    }

    fn draft_layers<'d>(
        &self,
        name: SymId,
        frames: impl Iterator<Item = (u8, ScopedNames<'d>)>,
    ) -> SmallVec<[LocalLayer; 4]> {
        let mut layers = SmallVec::new();
        let mut continuation = None;
        for (frame, names) in frames {
            let mut index = names.draft.visible.get(&name).copied();
            let mut next = Some(names);
            while let Some(names) = next {
                // Replay the donor prefix in place, below the insertion's blocks
                // and any intervening text or definition-site views.
                if names.start < names.draft.donor_end
                    && let Some(levels) = self
                        .draft
                        .grafts
                        .as_ref()
                        .and_then(|g| g.escaped.get(&(frame, name)))
                {
                    layers.extend(levels.iter().enumerate().map(|(i, level)| LocalLayer {
                        frame: 0,
                        block: None,
                        imports: level.imports,
                        source: LevelNames::Caller(frame, name, i),
                    }));
                    break;
                }
                let block = names.enclosing();
                next = block.map(|(_, parent)| parent);
                // Skip superseded forward placeholders and, on entry, any
                // nested caller blocks below the expansion's definition.
                index = index.and_then(|i| names.index(i));
                // Keep physical frames for slot and forward-declaration owners.
                // Rank the cumulative view once, alongside the first binding in
                // this block (or the receiver itself if the name is absent).
                let mut imports = continuation.take().unwrap_or_else(|| names.level_imports());
                if names.splice().is_some() {
                    let bound = index.is_some_and(|i| i >= names.start);
                    continuation = Some(if bound { None } else { imports.take() });
                }
                layers.push(LocalLayer {
                    frame,
                    block: block.and_then(|(id, _)| id),
                    source: LevelNames::Draft {
                        index,
                        start: names.start,
                    },
                    imports,
                });
            }
        }
        layers
    }

    /// The current activation owns its own admission path. Borrowed
    /// siblings are requested in their original activation when reached.
    pub(super) fn layer_procedures(
        &self,
        layer: &LocalLayer,
        name: SymId,
    ) -> impl Iterator<Item = (LocalProcRef, LocalDeclOwner)> {
        let owner = match layer.source {
            LevelNames::Draft { start, .. } if layer.frame != 0 => {
                Some((self.layer_draft(layer), start))
            },
            _ => None,
        };
        owner
            .into_iter()
            .flat_map(move |(draft, start)| draft.level_procedures(start, name))
    }

    pub(super) fn layer_bindings(&self, layer: &LocalLayer) -> impl Iterator<Item = &LocalName> {
        let source = layer.source;
        let mut cursor = match source {
            LevelNames::Draft { index, .. } => index,
            LevelNames::Graft(..) | LevelNames::Caller(..) => Some(0),
        };
        let draft = self.layer_draft(layer);
        let grafts = self.draft.grafts.as_deref();
        std::iter::from_fn(move || match source {
            LevelNames::Draft { start, .. } => {
                let index = cursor.filter(|&i| i >= start)?;
                let LexicalChange::Name(_, previous, ref binding) = draft.lexical[index] else {
                    unreachable!("name index")
                };
                cursor = previous;
                Some(binding)
            },
            LevelNames::Graft(id, level) => {
                let i = cursor?;
                cursor = Some(i + 1);
                grafts?.names[&id][level].bindings.get(i)
            },
            LevelNames::Caller(depth, name, level) => {
                let i = cursor?;
                cursor = Some(i + 1);
                grafts?.escaped[&(depth, name)][level].bindings.get(i)
            },
        })
    }
}

impl BodyDraft {
    /// The child owns initializer syntax and checked rows. Give the surviving
    /// bindings homes in the surrounding scope only after the list succeeds.
    /// Ordinary scope exit has already removed nested blocks and loop bindings.
    fn splice_into(&mut self, parent: &mut Self) {
        for change in std::mem::take(&mut self.lexical)
            .into_iter()
            .skip(self.scope_start)
        {
            let LexicalChange::Name(name, _, mut binding) = change else {
                continue;
            };
            match &mut binding {
                LocalName::Storage(slot, source) => {
                    self.splice_slot(*slot, parent, *source);
                    continue;
                },
                LocalName::UsingPlace { base: slot, .. } => {
                    let outer = self.splice_slot(*slot, parent, None);
                    if outer.depth != 1 {
                        continue;
                    }
                    *slot = outer.slot;
                },
                LocalName::Procedure(_, source) => *source = ProcOrigin::Captured,
                LocalName::Register(_) | LocalName::Forward { .. } => continue,
                _ => {},
            }
            parent.bind_name(name, binding);
        }
    }

    fn splice_slot(
        &mut self,
        slot: LocalSlotId,
        parent: &mut Self,
        source: Option<SlotOrigin>,
    ) -> OuterLocal {
        // Explicit backtick exports already have a reserved destination.
        let index = slot.index();
        if let Some(outer) = self.outer_targets[index] {
            return outer;
        }
        let home = parent.add_binding(
            LocalInfo {
                initializer: None,
                ..self.locals[index]
            },
            source,
        );
        parent.local_values[home.index()] = self.local_values[index];
        let outer = OuterLocal {
            depth: 1,
            slot: home,
        };
        self.outer_targets[index] = Some(outer);
        self.rows.outer_declarations.push((slot, outer));
        outer
    }
}

#[derive(Clone, Copy)]
pub(super) struct StorageExport {
    source: SlotOrigin,
    slot: LocalSlotId,
    info: LocalInfo,
    value: LocalValue,
}

#[derive(Clone, Copy)]
enum ExportBinding {
    Storage(StorageExport),
    Procedure(SymId, DefId),
}

/// The workspace's lexical variants for detached argument expressions. No
/// interner is allocated unless a trial actually publishes to a later site.
#[derive(Default)]
pub struct ArgumentContexts(std::sync::OnceLock<Box<PublicationTable>>);

type PublicationTable = jai_core::ShardedInterner<Box<[Publication]>, 0, 8>;

impl ArgumentContexts {
    fn intern(&self, entries: &[Publication]) -> ArgumentContextId {
        use std::hash::BuildHasher;
        let hash = rustc_hash::FxBuildHasher;
        ArgumentContextId::from_u32(self.0.get_or_init(Box::default).intern_with(
            hash.hash_one(entries),
            |other| entries == &**other,
            |other| hash.hash_one(other),
            |_| entries.into(),
        ))
    }

    /// Recreate the publication key for the same occurrences in earlier
    /// frames. Keep values, types, declarations and publication order exact.
    pub fn remap_origins(
        &self,
        id: ArgumentContextId,
        previous: impl Fn(FragmentId) -> FragmentId,
    ) -> ArgumentContextId {
        let mut entries = SmallVec::<[Publication; 2]>::from_slice(self.get(id));
        for entry in &mut entries {
            let Published::Storage(origin, ..) = &mut entry.binding else {
                continue;
            };
            let fragment = match origin {
                SlotOrigin::Declaration { fragment, .. } => fragment,
                SlotOrigin::ForValue(site) | SlotOrigin::ForIndex(site) => &mut site.fragment,
            };
            *fragment = previous(*fragment);
        }
        self.intern(&entries)
    }

    fn get(&self, id: ArgumentContextId) -> &[Publication] {
        self.0
            .get()
            .and_then(|contexts| contexts.get(id.to_u32()))
            .expect("issued argument context")
    }
}

/// A detached operand outlives the trial that first checked it. Its source
/// and enclosing activation identify the common lexical base; only preceding
/// argument publications can differ. Keep their meaning, not provisional
/// slot numbers, reservation links or worker-local cache IDs.
#[derive(Default)]
struct ArgumentContext(SmallVec<[Publication; 1]>);

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct Publication {
    frame: usize,
    depth: u8,
    name: SymId,
    binding: Published,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Published {
    Storage(SlotOrigin, TypeId, bool, LocalValue),
    Procedure(DefId),
}

impl ArgumentContext {
    fn append(&mut self, frame: usize, draft: &BodyDraft, args: &calls::OperandInvocations) {
        let (names, exports) = args.root;
        // These are the two publication paths in inline_draft: names now
        // living in this caller, and names still on their way to an ancestor.
        for change in &draft.lexical[names..] {
            let LexicalChange::Name(name, _, binding) = change else {
                continue;
            };
            let binding = match *binding {
                LocalName::Storage(slot, Some(source)) => {
                    let info = draft.locals[slot.index()];
                    Published::Storage(
                        source,
                        info.ty,
                        info.mutable,
                        draft.local_values[slot.index()],
                    )
                },
                LocalName::Procedure(def, ProcOrigin::Captured) => Published::Procedure(def),
                _ => continue,
            };
            self.0.push(Publication {
                frame,
                depth: 0,
                name: *name,
                binding,
            });
        }
        for export in &draft.pending_exports.log[exports..] {
            if export.hidden_at.is_some() {
                continue;
            }
            let (depth, name) = export.key();
            let binding = match export.binding {
                ExportBinding::Storage(row) => {
                    Published::Storage(row.source, row.info.ty, row.info.mutable, row.value)
                },
                ExportBinding::Procedure(_, def) => Published::Procedure(def),
            };
            self.0.push(Publication {
                frame,
                depth,
                name,
                binding,
            });
        }
    }

    fn intern(self, world: &dyn CheckWorld) -> Option<ArgumentContextId> {
        if self.0.is_empty() {
            return None;
        }
        Some(world.argument_contexts()?.intern(&self.0))
    }
}

impl BodyChecker<'_, '_> {
    fn publications(&self, inherited: Option<ArgumentContextId>) -> ArgumentContext {
        let mut context = ArgumentContext::default();
        if let Some(parent) = inherited {
            // Rechecking a whole assertion adds the condition's own call
            // trials to the publications already present at the assertion.
            let contexts = self
                .world
                .argument_contexts()
                .expect("issued argument context");
            context.0.extend_from_slice(contexts.get(parent));
        }
        if let Some(args) = &self.invocations {
            context.append(0, self.draft, args);
        }
        for (i, frame) in self.frames.iter().rev().enumerate() {
            if let Some(args) = frame.arguments {
                context.append(i + 1, frame.draft, args);
            }
        }
        context
    }

    pub(super) fn argument_context(&self) -> Option<ArgumentContextId> {
        self.publications(None).intern(self.world)
    }

    pub(super) fn run_context(
        &mut self,
        id: jai_ir::LocalDirectiveId,
        inherited: Option<ArgumentContextId>,
    ) -> Checked<Option<ArgumentContextId>> {
        let mut context = self.publications(inherited);
        if !context.0.is_empty()
            && let Some(names) = self.run_inputs(id)?
        {
            // An unrelated declaration cannot create another execution of
            // the same #run. A caller frame may feed an expansion formal
            // under a different name, so only project this frame's names.
            context
                .0
                .retain(|p| p.frame != 0 || p.depth != 0 || names.contains(&p.name));
        }
        Ok(context.intern(self.world))
    }
}

#[derive(Clone, Copy)]
pub(super) struct Export {
    depth: u8,
    binding: ExportBinding,
    hidden_at: Option<std::num::NonZeroU8>,
    previous: Option<usize>,
}

impl Export {
    fn key(&self) -> (u8, SymId) {
        let name = match self.binding {
            ExportBinding::Storage(row) => row.info.name,
            ExportBinding::Procedure(name, _) => name,
        };
        (self.depth, name)
    }
}

#[derive(Default)]
pub(super) struct PendingExports {
    log: Vec<Export>,
    by_name: FxHashMap<(u8, SymId), usize>,
    count: FxHashMap<u8, usize>,
}

impl PendingExports {
    pub fn len(&self) -> usize {
        self.log.len()
    }
    // Keep only the reservations. The receiving draft owns both indexes.
    pub fn take_after(&mut self, mark: usize) -> Vec<Export> {
        let result = self.log[mark..].to_vec();
        self.rollback(mark);
        result
    }
    pub fn append(&mut self, pending: &[Export]) {
        for &row in pending {
            self.add(row);
        }
    }
    pub(super) fn procedure(&mut self, depth: u8, name: SymId, def: DefId) {
        self.add(Export {
            depth,
            binding: ExportBinding::Procedure(name, def),
            hidden_at: None,
            previous: None,
        });
    }
    fn add(&mut self, export: Export) {
        if matches!(export.binding, ExportBinding::Storage(_)) {
            *self.count.entry(export.depth).or_default() += 1;
        }
        self.resume(export);
    }
    /// A late inference operand needs the earlier shadow chains, but the
    /// suspended exports still own their slots. Only the speculative log may
    /// change order: it rolls back before the concrete call allocates homes.
    pub(super) fn suspend(&mut self, mark: usize, stack: &mut Vec<Export>) {
        stack.extend(self.log[mark..].iter().rev().copied());
        self.hide_after(mark);
        self.log.truncate(mark);
    }
    pub(super) fn resume(&mut self, mut export: Export) {
        if export.hidden_at.is_none() {
            export.previous = self.by_name.insert(export.key(), self.log.len());
        }
        self.log.push(export);
    }
    /// A declaration inside real braces can expose its name to a nested
    /// caller splice, not to code after the block. The checked slots still
    /// need their reserved homes and caller-chosen names, even after lookup ends.
    pub fn hide_after(&mut self, mark: usize) {
        for row in self.log.iter_mut().skip(mark).rev() {
            if row.hidden_at.is_some() {
                continue;
            }
            let key = row.key();
            if let Some(index) = row.previous {
                self.by_name.insert(key, index);
            } else {
                self.by_name.remove(&key);
            }
            // Forwarding reduces depth, but cannot move the lifetime boundary.
            row.hidden_at = std::num::NonZeroU8::new(row.depth);
        }
    }
    pub fn rollback(&mut self, mark: usize) {
        self.hide_after(mark);
        while self.log.len() > mark {
            let row = self.log.pop().expect("owned export");
            if matches!(row.binding, ExportBinding::Storage(_)) {
                *self.count.get_mut(&row.depth).expect("owned reservation") -= 1;
            }
        }
    }
    fn for_name(&self, depth: u8, name: SymId) -> impl Iterator<Item = &ExportBinding> {
        let newest = self.by_name.get(&(depth, name)).copied();
        std::iter::successors(newest, |&i| self.log[i].previous).map(|i| &self.log[i].binding)
    }
    fn count(&self, depth: u8) -> usize {
        self.count.get(&depth).copied().unwrap_or(0)
    }
}

impl Rows {
    pub(super) fn loop_control(&mut self, id: LocalStmtId, control: CheckedControl) {
        if let CheckedControl::LoopHook(hook) = control {
            self.pending_transfers
                .push(((), PendingTransfer::Hook(hook)));
        }
        self.controls.push((id, control));
    }
}

pub(super) enum InsertionCheck<'a> {
    Source(
        jai_ir::LocalDirectiveId,
        Operand,
        EntryPass<'a>,
        Option<&'a mut Option<Val>>,
    ),
    Prefix(jai_ir::List<LocalStmtId>, &'a mut blocks::Projection),
}

#[derive(Default)]
pub(super) struct InlineOptions<'a> {
    pub registers: &'a [(usize, RegisterLocal)],
    pub constants: &'a [(u32, ConstId)],
    pub for_names: Option<(SymId, SymId)>,
    pub lexical_owner: Option<ExpansionOwner>,
    pub insertion: Option<(&'a InsertionSource<'a>, InsertionCheck<'a>)>,
    pub variadic: Option<ParameterHeader>,
}

impl LoopScope {
    fn escape_depth(&self, text: bool) -> u8 {
        match self.parent {
            LoopParent::ForBody { depth, .. } => depth,
            LoopParent::Insertion => u8::from(text),
            _ => 0,
        }
    }
}

impl<'a> BodyChecker<'a, '_> {
    fn text_splice(&self) -> bool {
        matches!(self.control.parent, LoopParent::Insertion)
            && matches!(
                self.fragment.origin(),
                jai_ir::FragmentOrigin::InsertText { .. }
            )
    }

    /// Text and inserted loop bodies own rows, not macro boundaries. Resume
    /// backtick counting where the body was authored, keeping the physical
    /// distance for the caller's slot (including any intervening iterators).
    pub(super) fn escaped_depth(&self, mut ticks: u8) -> Option<u8> {
        let mut depth = 0u8;
        let mut owner = self.control.escape_depth(self.text_splice());
        while ticks != 0 {
            if owner == 0 {
                ticks -= 1;
            }
            depth = depth.checked_add(owner.max(1))?;
            let frame = self.ancestor(depth)?;
            owner = frame.control.escape_depth(frame.text_splice);
        }
        Some(depth)
    }

    pub(super) fn ancestor(&self, depth: u8) -> Option<FrameView<'a, '_>> {
        let idx = self.frames.len().checked_sub(usize::from(depth))?;
        self.frames.get(idx).copied()
    }

    /// Bare break and continue follow the invocation stack, including
    /// insertion hooks. Named targets still follow lexical bindings. Keep the
    /// physical distance so lowering unwinds each exited scope exactly once.
    pub(super) fn loop_operation(
        &mut self,
        mut depth: u8,
        mut label: Option<SymId>,
        op: LoopOperation,
        span: TextRange,
    ) -> Checked<CheckedControl> {
        let ancestor = |depth| {
            self.ancestor(depth)
                .map(|frame| frame.control)
                .ok_or_else(|| match op {
                    LoopOperation::Remove => {
                        invalid(span, "backticked remove has no enclosing frame")
                    },
                    _ => invalid(span, "transfer has no enclosing frame"),
                })
        };
        let mut scope = if depth == 0 {
            &self.control
        } else {
            ancestor(depth)?
        };
        let mut loops = scope.loops.as_slice();
        let start = depth;
        let mut limit = self.frames.len();
        loop {
            let target = loops
                .iter()
                .rev()
                .find(|active| label.is_none() || active.label == label);
            let parent = scope.parent;
            if op == LoopOperation::Remove {
                if let Some(active) = target {
                    if active.kind == LoopKind::Slice {
                        let target = active.statement;
                        self.require_live_target(depth, ControlTarget::Loop(target), span)?;
                        return Ok(CheckedControl::Remove { depth, target });
                    }
                    if label.is_some() {
                        return Err(invalid(span, "target loop does not support remove"));
                    }
                }
                // A generic insertion only replaces bare remove. A custom iterator
                // owns its public binding even if it has no removal replacement.
                let iterator =
                    matches!(parent, LoopParent::ForBody { label: own, .. } if label == Some(own));
                if label.is_none() || iterator {
                    let hook = scope.hooks.on_remove.ok_or_else(|| match label {
                        Some(name) => invalid(span, format!("loop {name} does not support remove")),
                        None => invalid(
                            span,
                            "remove requires an active removable loop or insertion hook",
                        ),
                    })?;
                    return self.loop_hook(depth, hook, span);
                }
            }
            // Cases do not capture an enclosing loop's break. Publish the
            // resolved destination once, including local unnamed transfers.
            if let Some(active) = target {
                let target = active.statement;
                self.require_live_target(depth, ControlTarget::Loop(target), span)?;
                return Ok(CheckedControl::LoopTransfer { depth, target });
            }
            if label.is_none()
                && depth == start
                && op == LoopOperation::Break
                && let Some(body) = scope.switch
            {
                self.require_live_target(depth, ControlTarget::Switch, span)?;
                if self.evaluated() {
                    let exit = PendingTransfer::SwitchExit {
                        frame: self.frames.len() - usize::from(depth),
                        body,
                    };
                    self.draft.rows.pending_transfers.push(((), exit));
                }
                return Ok(CheckedControl::LoopTransfer {
                    depth,
                    target: body,
                });
            }
            // The public iterator loop ends at its implementation frame.
            // A hookless insertion outside any implementation loop must not
            // accidentally break an unrelated loop enclosing the call.
            if let LoopParent::ForBody {
                depth: owner,
                label: own,
            } = parent
                && (label.is_none() || label == Some(own))
            {
                label = None;
                limit = limit.min(usize::from(depth) + usize::from(owner) - 1);
            }
            let distance = if label.is_none() {
                let hook = match op {
                    LoopOperation::Break => scope.hooks.on_break,
                    LoopOperation::Continue => scope.hooks.on_continue,
                    LoopOperation::Remove => unreachable!("bare remove resolved above"),
                };
                if let Some(hook) = hook {
                    return self.loop_hook(depth, hook, span);
                }
                if usize::from(depth) >= limit {
                    break;
                }
                1
            } else {
                match parent {
                    LoopParent::None => break,
                    LoopParent::Insertion => 1,
                    LoopParent::ForBody { depth, .. } | LoopParent::Definition { depth, .. } => {
                        depth
                    },
                }
            };
            depth = depth
                .checked_add(distance)
                .ok_or_else(|| invalid(span, "transfer nesting too deep"))?;
            scope = ancestor(depth)?;
            loops = scope.loops.as_slice();
            if label.is_some()
                && let LoopParent::Definition { enclosing_loop, .. } = parent
            {
                loops = if let Some(id) = enclosing_loop {
                    let Some(last) = loops.iter().rposition(|active| active.statement == id) else {
                        break;
                    };
                    &loops[..=last]
                } else {
                    &[]
                };
            }
        }
        Err(if let Some(label) = label {
            invalid(span, format!("no enclosing loop named {label}"))
        } else {
            invalid(span, "loop control outside a loop")
        })
    }

    // Replacement code executes in the inserter, not the inserted body.
    fn loop_hook(
        &self,
        depth: u8,
        hook: jai_ir::InsertHook,
        span: TextRange,
    ) -> Checked<CheckedControl> {
        let inserter = depth
            .checked_add(1)
            .ok_or_else(|| invalid(span, "transfer nesting too deep"))?;
        self.require_live_target(inserter, ControlTarget::Scope, span)?;
        Ok(CheckedControl::LoopHook(hook))
    }

    pub(super) fn for_binding_name(&self, name: SymId) -> SymId {
        match (self.for_names, name) {
            (Some((value, _)), SymId::IT) => value,
            (Some((_, index)), SymId::IT_INDEX) => index,
            _ => name,
        }
    }

    pub(super) fn export_depth(&self, ticks: u8, span: TextRange) -> Checked<u8> {
        self.escaped_depth(ticks).ok_or_else(|| {
            invalid(
                span,
                "backticked declaration has no enclosing expansion frame",
            )
        })
    }

    pub(super) fn export_local(
        &mut self,
        source: SlotOrigin,
        info: LocalInfo,
        value: LocalValue,
        depth: u8,
        span: TextRange,
    ) -> Checked<OuterLocal> {
        let depth = self.export_depth(depth, span)?;
        let owner = self.frames.len() - usize::from(depth);
        let frame = &self.frames[owner];
        let reserved = self.frames[owner + 1..]
            .iter()
            .enumerate()
            .map(|(idx, frame)| frame.draft.pending_exports.count((idx + 1) as u8))
            .sum::<usize>();
        let index = frame.draft.locals.len() + reserved + self.draft.pending_exports.count(depth);
        let slot = LocalSlotId::from_u32(u32::try_from(index).expect("local slot overflow"));
        let to = OuterLocal { depth, slot };
        self.draft.pending_exports.add(Export {
            depth,
            binding: ExportBinding::Storage(StorageExport {
                source,
                slot,
                info,
                value,
            }),
            hidden_at: if info.name == SymId::EMPTY {
                std::num::NonZeroU8::new(depth)
            } else {
                None
            },
            previous: None,
        });
        Ok(to)
    }

    pub(super) fn local_declaration_location(
        &self,
        OuterLocal { depth, slot }: OuterLocal,
    ) -> Option<(FileId, TextRange)> {
        let (draft, fragment) = if depth == 0 {
            (&*self.draft, self.fragment)
        } else {
            let frame = self.ancestor(depth)?;
            (frame.draft, self.world.signature_fragment(frame.fragment)?)
        };
        draft
            .rows
            .last_matching(
                |rows| &rows.declarations,
                |mark| mark.declarations,
                |(_, slots)| slots.contains(&slot),
            )
            .and_then(|(id, _)| {
                Some((
                    fragment.file(),
                    fragment.syntax_span(fragment.declaration(*id).syntax)?,
                ))
            })
    }

    /// Lookups and compile-time snapshots follow the same lexical chain.
    /// Text splices are transparent; Code selects its own capture, not all
    /// the expansion frames between the capture and the insertion.
    pub(super) fn lexical_parents(&self) -> impl Iterator<Item = (u8, ScopedNames<'_>)> {
        self.lexical_parents_from(0, self.lexical_parent, self.lexical_capture)
    }

    fn lexical_parents_from<'s>(
        &'s self,
        base: u8,
        parent: Option<(u8, ScopedNames<'s>)>,
        capture: Option<u8>,
    ) -> impl Iterator<Item = (u8, ScopedNames<'s>)> {
        let mut parent = parent.and_then(|(depth, names)| Some((base.checked_add(depth)?, names)));
        let mut capture = capture.and_then(|depth| base.checked_add(depth));
        std::iter::from_fn(move || {
            let (depth, names) = parent?;
            let next = if self.ancestor(depth)?.text_splice {
                depth.checked_add(1)
            } else {
                capture.take().filter(|&outer| outer > depth)
            };
            parent = next.and_then(|d| Some((d, self.ancestor(d)?.draft.names())));
            Some((depth, names))
        })
    }

    pub(super) fn lookup_names(&self, depth: u8) -> impl Iterator<Item = (u8, ScopedNames<'_>)> {
        let (names, parent, capture) = if depth == 0 {
            (
                self.draft.names(),
                self.lexical_parent.filter(|_| self.borrows_lookup_parent()),
                self.lexical_capture,
            )
        } else {
            let caller = self.ancestor(depth).expect("validated escape depth");
            (
                caller.draft.names(),
                caller.lexical_parent,
                caller.lexical_capture,
            )
        };
        std::iter::once((depth, names)).chain(self.lexical_parents_from(depth, parent, capture))
    }

    fn borrowed_binding<'s>(
        &'s self,
        depth: u8,
        names: ScopedNames<'s>,
        name: SymId,
    ) -> Option<(u8, &'s LocalName)> {
        if let Some(binding) = names.binding(name) {
            return Some((depth, binding));
        }
        let levels = self.draft.grafts.as_ref()?.escaped.get(&(depth, name))?;
        Some((0, levels.iter().find_map(|level| level.bindings.first())?))
    }

    pub(super) fn lookup_escape_depth(
        &self,
        mut ticks: u8,
        node: Option<LocalExprId>,
    ) -> Option<u8> {
        let mut depth = 0u8;
        let mut control = &self.control;
        let mut syntax = node.map_or_else(
            || self.fragment.context(),
            |id| {
                self.fragment
                    .node_context(jai_ir::LocalNode::Expression(id))
            },
        );
        while ticks != 0 {
            // A custom iterator body crosses to its author. Otherwise follow
            // syntax provenance: scope() does not turn Code into text.
            let step = if let LoopParent::ForBody { depth, .. } = control.parent {
                depth
            } else {
                match self.world.hygiene(syntax) {
                    HygieneFrame::Expand { .. } => ticks -= 1,
                    HygieneFrame::Insert {
                        text_splice: true, ..
                    } => {},
                    _ => return None,
                }
                1
            };
            depth = depth.checked_add(step)?;
            let frame = self.ancestor(depth)?;
            control = frame.control;
            syntax = frame.syntax;
        }
        Some(depth)
    }

    /// Consult an occurrence override only for a grafted free name. A local
    /// declaration inside the fragment still shadows the captured environment.
    pub(super) fn local_target(
        &self,
        name: SymId,
        ticks: u8,
        node: Option<LocalExprId>,
    ) -> Option<(u8, Option<&LocalName>)> {
        let (depth, entry) = if ticks != 0 {
            let depth = self.lookup_escape_depth(ticks, node)?;
            self.lookup_names(depth)
                .find_map(|(frame, names)| self.borrowed_binding(frame, names, name))
                .map_or((depth, None), |(frame, binding)| (frame, Some(binding)))
        } else {
            let index = self.draft.visible.get(&name).copied();
            let entry = if let Some(levels) = self.graft(name, node) {
                levels.iter().find_map(|level| level.bindings.first())
            } else {
                index.map(|i| self.draft.binding_at(i))
            };
            if entry.is_some() {
                (0, entry)
            } else {
                let mut target = None;
                for (depth, parent) in self.lexical_parents() {
                    if let Some((frame, binding)) = self.borrowed_binding(depth, parent, name) {
                        target = Some((frame, Some(binding)));
                        break;
                    }
                    target = Some((depth, None));
                }
                target?
            }
        };
        if let Some(&LocalName::Captured {
            depth: distance,
            index,
        }) = entry
        {
            let depth = depth.checked_add(distance)?;
            return Some((depth, Some(self.ancestor(depth)?.draft.binding_at(index))));
        }
        Some((depth, entry))
    }

    pub(super) fn local(
        &mut self,
        name: SymId,
        ticks: u8,
        node: Option<LocalExprId>,
        span: TextRange,
    ) -> Checked<LocalRead<'_>> {
        self.unique_local(name, ticks, node, span)?
            .ok_or_else(|| invalid(span, format!("ambiguous name `{name}`")))
    }

    /// Look for a single live import ahead of a local binding. Single-name
    /// probes never expand a callable alias. An ambiguity also hides the local.
    pub(super) fn nearer_import(
        &self,
        name: SymId,
        ticks: u8,
        node: Option<LocalExprId>,
        span: TextRange,
        bypasses: &mut Vec<PendingBypass>,
    ) -> Checked<ImportShadow> {
        // A live binding short-circuits ordinary namespace lookup only if
        // no nearer view supplies this spelling. Escapes retain their frame.
        for layer in self.lookup_layers(name, ticks, node) {
            let peer = self.layer_bindings(&layer).next();
            if peer.is_some_and(|binding| !self.live_promotion(&layer, binding)) {
                break;
            }
            let Some(scope) = layer.imports else {
                if peer.is_some() {
                    break;
                }
                continue;
            };
            let promoted = peer.is_some();
            let same = match peer {
                Some(LocalName::UsingStatic(def)) => Some(*def),
                _ => None,
            };
            let request = LookupRequest {
                site: LookupSite {
                    scope,
                    syntax: jai_ir::ROOT_SYNTAX_CONTEXT,
                },
                symbol: name,
                backticks: 0,
                kind: LookupKind::Single,
                type_query: self.demand == ExpressionDemand::TypeQuery,
                span,
                consumer: self.consumer,
            };
            let answer =
                self.lookup_result(span, scope::lookup_namespace(self.world, request, bypasses))?;
            if promoted {
                if answer == LookupAnswer::NotFound
                    || matches!(answer, LookupAnswer::Single(hit) if Some(hit.def) == same)
                {
                    break;
                }
                return Ok(ImportShadow::Ambiguous);
            }
            match answer {
                LookupAnswer::NotFound => continue,
                LookupAnswer::Single(hit) => return Ok(ImportShadow::Single(hit.def)),
                LookupAnswer::Ambiguous(_) => {
                    return Ok(ImportShadow::Ambiguous);
                },
                LookupAnswer::Automatic(_)
                | LookupAnswer::InferenceInput(_)
                | LookupAnswer::Receiver(..)
                | LookupAnswer::Overloads(_) => {
                    unreachable!("single lookup cannot return overloads")
                },
            }
        }
        Ok(ImportShadow::None)
    }

    /// None means competing views, not absence. Syntax capture and assembly
    /// bindings need not demand a unique Jai value for every spelling.
    pub(super) fn unique_local(
        &mut self,
        name: SymId,
        ticks: u8,
        node: Option<LocalExprId>,
        span: TextRange,
    ) -> Checked<Option<LocalRead<'_>>> {
        if ticks != 0
            || self.draft.import_scope.is_some()
            || self.lexical_parent.is_some()
            || self.graft(name, node).is_some()
        {
            let mut bypasses = self.take_bypasses();
            let result = self.nearer_import(name, ticks, node, span, &mut bypasses);
            self.draft.bypasses = bypasses;
            match result? {
                ImportShadow::None => {},
                ImportShadow::Single(def) => return Ok(Some(LocalRead::View(def))),
                ImportShadow::Ambiguous => return Ok(None),
            }
        }
        let local = self.probe_local(name, ticks, node);
        if matches!(local, LocalRead::Bound {
            binding: LocalName::Poisoned,
            ..
        }) {
            return Err(CheckError::Poisoned);
        }
        if let LocalRead::Bound {
            binding: &LocalName::PendingProcedure(site, owner),
            ..
        } = local
        {
            return Err(CheckError::Wait(
                WaitTarget::ReadLocalProcedure(site, owner),
                span,
            ));
        }
        if let LocalRead::Bound {
            depth,
            binding: &LocalName::Forward { stmt, block, .. },
            ..
        } = local
        {
            return Err(CheckError::Forward {
                frame: self.frames.len() - usize::from(depth),
                block,
                stmt,
                name,
            });
        }
        Ok(Some(local))
    }

    /// A module captured before its declaration is represented by a static
    /// declaration, not a local slot. Demand its header only on qualification.
    pub(super) fn local_qualifier(
        &mut self,
        name: SymId,
        ticks: u8,
        node: Option<LocalExprId>,
        span: TextRange,
    ) -> Checked<LocalQualifier<'a>> {
        let pool = self.pool();
        let local = self.local(name, ticks, node, span)?;
        Ok(if let Some(module) = local.stored_module() {
            LocalQualifier::Module(module)
        } else if let Some(def) = local.selected_static() {
            match self.header_for(def, span)? {
                Header::Module(module) => LocalQualifier::Module(*module),
                header => LocalQualifier::Static(def, header),
            }
        } else if let LocalRead::Bound {
            draft,
            binding: &LocalName::Storage(slot, _),
            ..
        } = local
            && let Some(alias) = draft.baked_type(slot, pool)
        {
            LocalQualifier::Type(alias)
        } else if let Some(alias) = local.ty() {
            LocalQualifier::Type(alias)
        } else if let LocalRead::Bound {
            binding: &LocalName::Incoming { ty, .. },
            ..
        } = local
        {
            LocalQualifier::Other(Some(ty))
        } else if matches!(local, LocalRead::Missing) {
            LocalQualifier::Missing
        } else {
            LocalQualifier::Other(local.value_type().map(ReceiverType::Concrete))
        })
    }

    /// Visit one destination's shadow chain in the same order as after the
    /// intervening expansions return and their logs are joined.
    fn pending_bindings(&self, depth: u8, name: SymId) -> impl Iterator<Item = &ExportBinding> {
        std::iter::once(&*self.draft)
            .chain(self.frames.iter().rev().map(|frame| frame.draft))
            .zip((1..=depth).rev())
            .flat_map(move |(draft, distance)| draft.pending_exports.for_name(distance, name))
    }

    fn pending_export(&self, depth: u8, name: SymId) -> Option<LocalRead<'_>> {
        Some(match self.pending_bindings(depth, name).next()? {
            ExportBinding::Storage(storage) => LocalRead::Exported(depth, storage),
            ExportBinding::Procedure(_, def) => LocalRead::Procedure {
                depth,
                name,
                def: *def,
            },
        })
    }

    pub(super) fn exported_family(&self, local: LocalRead<'_>) -> Option<scope::Hits> {
        let LocalRead::Procedure { depth, name, .. } = local else {
            return None;
        };
        let mut hits = scope::Hits::new();
        for binding in self.pending_bindings(depth, name) {
            let ExportBinding::Procedure(_, def) = binding else {
                break;
            };
            scope::merge(&mut hits, LookupHit::direct(*def, 0));
        }
        Some(hits)
    }

    /// The iterator reserves slots in the caller, but they are not published
    /// until after its body checks. Give the inserted body lexical aliases now
    /// so nested Code and local expansions capture those same slots.
    pub(super) fn bind_iteration(&mut self, depth: u8) {
        let Some((element, index)) = self.ancestor(depth - 1).and_then(|frame| frame.for_names)
        else {
            return;
        };
        for name in [element, index] {
            let Some(LocalRead::Exported(_, &row)) = self.pending_export(depth, name) else {
                continue;
            };
            let slot = self.draft.add_binding(
                LocalInfo {
                    initializer: None,
                    ..row.info
                },
                Some(row.source),
            );
            self.draft.local_values[slot.index()] = row.value;
            self.draft.outer_targets[slot.index()] = Some(OuterLocal {
                depth,
                slot: row.slot,
            });
        }
    }

    pub(super) fn probe_local(
        &self,
        name: SymId,
        ticks: u8,
        node: Option<LocalExprId>,
    ) -> LocalRead<'_> {
        let name = if ticks == 0 {
            name
        } else {
            self.for_binding_name(name)
        };
        // Do not mistake a borrowed defining block for the selected caller:
        // pending exports only belong to the activation chosen by the escape.
        if ticks != 0
            && let Some(depth) = self.lookup_escape_depth(ticks, node)
            && let Some(row) = self.pending_export(depth, name)
        {
            return row;
        }
        let Some((depth, entry)) = self.local_target(name, ticks, node) else {
            return LocalRead::Missing;
        };
        let draft = if depth == 0 {
            &*self.draft
        } else {
            // A definition-site read must not pick up a pending export from
            // an intervening caller (e.g. an inner iterator's implicit `it`).
            if ticks == 0
                && !matches!(self.control.parent, LoopParent::Definition { .. })
                && let Some(row) = self.pending_export(depth, name)
            {
                return row;
            }
            self.frames[self.frames.len() - usize::from(depth)].draft
        };
        match entry {
            Some(binding) => LocalRead::Bound {
                depth,
                draft,
                binding,
            },
            None => LocalRead::Missing,
        }
    }

    /// A returned producer may have moved the declaration to the destination
    /// or left it reserved by an intervening expansion. Never match by name alone.
    pub(super) fn exported_storage(
        &self,
        name: SymId,
        source: SlotOrigin,
    ) -> Option<(OuterLocal, LocalInfo, LocalValue)> {
        if let Some((depth, index)) = source.live(name, &self.frames) {
            let draft = self.ancestor(depth)?.draft;
            return LocalRead::Bound {
                depth,
                draft,
                binding: draft.binding_at(index),
            }
            .storage();
        }
        for (i, frame) in self.frames.iter().rev().enumerate() {
            for row in frame.draft.pending_exports.log.iter().rev() {
                if row.hidden_at.is_none()
                    && let ExportBinding::Storage(storage) = &row.binding
                    && storage.source == source
                {
                    let depth = u8::try_from(i + 1).ok()?.checked_add(row.depth)?;
                    return LocalRead::Exported(depth, storage).storage();
                }
            }
        }
        None
    }

    pub(super) fn local_access(
        &self,
        name: SymId,
        ticks: u8,
    ) -> Option<(Binding, LocalInfo, LocalValue)> {
        self.probe_local(name, ticks, None)
            .storage()
            .map(|(target, info, value)| (target.binding(), info, value))
    }
}

pub(super) enum LocalQualifier<'a> {
    Module(ModuleInstanceId),
    Static(DefId, &'a Header),
    Type(TypeAnnotation),
    Other(Option<ReceiverType>),
    Missing,
}

pub(super) enum ImportShadow {
    None,
    Single(DefId),
    Ambiguous,
}

/// The selected binding, shared by namespace, call, place and value consumers.
#[derive(Clone, Copy)]
pub(super) enum LocalRead<'d> {
    Bound {
        depth: u8,
        draft: &'d BodyDraft,
        binding: &'d LocalName,
    },
    View(DefId),
    Exported(u8, &'d StorageExport),
    Procedure {
        depth: u8,
        name: SymId,
        def: DefId,
    },
    Missing,
}

impl LocalRead<'_> {
    pub(super) fn value_type(self) -> Option<TypeId> {
        self.storage()
            .map(|(_, local, _)| local.ty)
            .or_else(|| self.constant().map(|(ty, _)| ty))
    }

    pub(super) fn slot_origin(self) -> Option<SlotOrigin> {
        match self {
            Self::Bound {
                binding: &LocalName::Storage(_, source),
                ..
            } => source,
            Self::Exported(_, row) => Some(row.source),
            _ => None,
        }
    }

    pub(super) fn storage(self) -> Option<(OuterLocal, LocalInfo, LocalValue)> {
        match self {
            Self::Bound {
                depth,
                draft,
                binding: &LocalName::Storage(slot, _),
            } => {
                let target =
                    draft.outer_targets[slot.index()].map_or(OuterLocal { depth, slot }, |outer| {
                        OuterLocal {
                            depth: depth + outer.depth,
                            slot: outer.slot,
                        }
                    });
                Some((
                    target,
                    draft.locals[slot.index()],
                    draft.local_values[slot.index()],
                ))
            },
            Self::Exported(depth, row) => Some((
                OuterLocal {
                    depth,
                    slot: row.slot,
                },
                row.info,
                row.value,
            )),
            _ => None,
        }
    }

    pub(super) fn stored_module(self) -> Option<ModuleInstanceId> {
        match self.storage()?.2 {
            LocalValue::Module(module) => Some(module),
            _ => None,
        }
    }

    /// Probe only a unique declaration. A qualifier can still be a value;
    /// let the actual read diagnose ambiguous fields at the base expression.
    pub(super) fn selected_static(self) -> Option<DefId> {
        match self {
            Self::Bound {
                binding: &LocalName::UsingStatic(def) | &LocalName::Pending(def),
                ..
            }
            | Self::View(def) => Some(def),
            _ => None,
        }
    }

    pub(super) fn using_static(self, name: SymId, span: TextRange) -> Checked<Option<DefId>> {
        match self {
            Self::Bound {
                binding: LocalName::AmbiguousUsing(_) | LocalName::AmbiguousStatics(..),
                ..
            } => Err(invalid(span, format!("ambiguous promoted type {name}"))),
            _ => Ok(self.selected_static()),
        }
    }

    pub(super) fn definition(self) -> Option<DefId> {
        match self {
            Self::Procedure { def, .. } => Some(def),
            Self::Bound {
                binding: &LocalName::Procedure(def, _),
                ..
            } => Some(def),
            _ => None,
        }
    }

    pub(super) fn ty(self) -> Option<TypeAnnotation> {
        match self {
            Self::Bound {
                binding: &LocalName::Type(ty),
                ..
            } => Some(ty),
            _ => None,
        }
    }

    pub(super) fn constant(self) -> Option<(TypeId, ConstId)> {
        match self {
            Self::Bound { binding, .. } => binding.promoted_constant().map(|(ty, id, _)| (ty, id)),
            _ => None,
        }
    }

    pub(super) fn using_place(
        self,
        name: SymId,
        span: TextRange,
        evaluated: bool,
    ) -> Checked<Option<(Place, Val)>> {
        let Self::Bound {
            depth,
            draft,
            binding,
        } = self
        else {
            return Ok(None);
        };
        if let Some(field) = draft.constant_projection(binding) {
            return Ok(Some(field.read()));
        }
        let (slot, path, ty, interface) = match *binding {
            LocalName::UsingPlace {
                base,
                ref path,
                ty,
                interface,
                ..
            } => (base, path.clone(), ty, interface),
            LocalName::Expired => {
                let help = "insert while the local is in scope, or use `#insert,scope()` to rebind";
                return Err(invalid(
                    span,
                    format!("captured local `{name}` is no longer in scope"),
                )
                .with_note(jai_core::DiagNote::help(help)));
            },
            LocalName::AmbiguousStatics(..) => {
                return Err(invalid(
                    span,
                    format!("ambiguous promoted declaration {name}"),
                ));
            },
            LocalName::AmbiguousUsing(sources) => {
                let mut error = invalid(span, format!("ambiguous promoted field `{name}`"));
                if let Some([a, b]) = sources
                    && a != b
                    && a != SymId::EMPTY
                    && b != SymId::EMPTY
                {
                    error = error.with_note(jai_core::DiagNote::help(format!(
                        "qualify the field as `{a}.{name}` or `{b}.{name}`"
                    )));
                }
                return Err(error);
            },
            _ => return Ok(None),
        };
        let base = draft.outer_targets[slot.index()].map_or(OuterLocal { depth, slot }, |outer| {
            OuterLocal {
                depth: depth + outer.depth,
                slot: outer.slot,
            }
        });
        let mutable = draft.promoted_mutable(slot, &path);
        let place = Place::LocalProjection {
            base,
            evaluated,
            ty: draft.locals[slot.index()].ty,
            path,
        };
        Ok(Some((place, Val {
            interface,
            category: if mutable {
                ValueCategory::Place
            } else {
                ValueCategory::IteratorPlace
            },
            ..Val::new(ty)
        })))
    }
}

pub(super) struct InlineResult {
    pub body: CheckedBody,
    value: Option<Val>,
    for_author: Option<std::num::NonZeroU8>,
}

impl<'a> BodyChecker<'a, '_> {
    pub(super) fn check_inline(
        &mut self,
        input: BodyInput<'a>,
        body_scope: ScopeId,
        site: TextRange,
        options: InlineOptions<'_>,
    ) -> Checked<InlineResult> {
        let mut draft = BodyDraft::default();
        let (value, for_author) =
            self.inline_draft(input, body_scope, site, options, &mut draft)?;
        self.draft.rows.warnings.append(&mut draft.rows.warnings);
        self.draft
            .rows
            .pending_transfers
            .append(&mut draft.rows.pending_transfers);
        let checked = draft.finish(input, BodyResult::Ordinary);
        self.draft.reads.extend(&checked.demanded_deps);
        Ok(InlineResult {
            body: checked,
            value,
            for_author,
        })
    }

    // Both visits use the same insertion environment and publish only after
    // success. A prefix borrows the child for lexical contributions only;
    // the source cursor alone owns checked code and insertion rows.
    fn inline_draft(
        &mut self,
        input: BodyInput<'a>,
        body_scope: ScopeId,
        site: TextRange,
        options: InlineOptions<'_>,
        draft: &mut BodyDraft,
    ) -> Checked<(Option<Val>, Option<std::num::NonZeroU8>)> {
        let mut for_author = None;
        let inserting = options.insertion.is_some();
        let replacements = match &options.insertion {
            Some((source, InsertionCheck::Source(id, ..))) => Some((*id, source.hooks)),
            _ => None,
        };
        // A quoted single `using` has no synthetic list wrapper, nor any
        // braces to own its bindings. Never splice an authored block here.
        let bare_using = inserting
            && matches!(input.fragment.root(),
            FragmentRoot::Statement(id) if matches!(input.fragment.stmt(id), StmtView::Using { .. }));
        let spliced = bare_using || (inserting && input.fragment.statement_splice().is_some());
        if bare_using
            || (spliced
                && options.insertion.as_ref().is_some_and(|(source, _)| {
                    matches!(source.destination, InsertDestination::Insertion)
                }))
        {
            draft.splice = Some(self.import_layer());
        }
        if options.insertion.is_none() {
            draft.seed_parameters(
                self.world,
                input.scope,
                input.signature,
                input.params,
                options.variadic,
            );
            draft.bind_results(self.world, input);
            for (i, &(formal, actual)) in options.registers.iter().enumerate() {
                let slot = LocalSlotId::from_u32(formal as u32);
                let outer = OuterLocal {
                    depth: 1,
                    slot: actual.slot,
                };
                draft.outer_targets[formal] = Some(outer);
                draft.rows.outer_declarations.push((slot, outer));
                // Two formals can denote the same register. Give them one
                // binding in the child so reads see preceding writes through either name.
                let canonical = options.registers[..i]
                    .iter()
                    .find(|(_, r)| r.slot == actual.slot)
                    .map_or(slot, |(first, _)| LocalSlotId::from_u32(*first as u32));
                draft.bind_name(
                    draft.locals[formal].name,
                    LocalName::Register(RegisterLocal {
                        slot: canonical,
                        fixed: actual.fixed,
                    }),
                );
            }
            for &(formal, value) in options.constants {
                if let Some(info) = draft.locals.get_mut(formal as usize) {
                    info.mutable = false;
                    let local = &mut draft.local_values[formal as usize];
                    *local = local.with_constant(value);
                }
            }
        }
        let result = {
            let mut frames: SmallVec<[FrameView<'_, '_>; 4]> =
                self.frames.iter().copied().collect();
            frames.push(FrameView {
                draft: self.draft,
                arguments: self.invocations.as_ref(),
                fragment: self.fragment_id,
                procedure: self.procedure,
                syntax: self.fragment.context(),
                text_splice: self.text_splice(),
                for_names: self.for_names,
                control: &self.control,
                lexical_parent: self.lexical_parent.filter(|_| self.borrows_lookup_parent()),
                lexical_capture: self.lexical_capture,
                has_donor: self.draft.donor_end != 0
                    || self.frames.last().is_some_and(|frame| frame.has_donor),
            });
            let mut checker = BodyChecker::new(
                self.world,
                input.fragment,
                input.fragment_id,
                body_scope,
                self.consumer,
                draft,
            );
            checker.ambient_context = self.ambient_context;
            checker.demand = self.demand;
            checker.fold = self.fold;
            checker.track_inputs = self.track_inputs;
            if self.evaluation.is_static() {
                checker.evaluation = self.evaluation;
            }
            if let Some(owner) = options.lexical_owner
                && let Some(depth) = frames
                    .iter()
                    .rev()
                    .position(|frame| frame.fragment == owner.fragment)
                    .and_then(|index| u8::try_from(index + 1).ok())
            {
                let mut names = frames[frames.len() - usize::from(depth)]
                    .draft
                    .names()
                    .at(owner.block)
                    .ok_or_else(|| {
                        invalid(site, "local expansion's defining block is no longer active")
                    })?;
                // Keep the live block's slots, even ones declared after the
                // expansion, but never borrow views opened after its definition.
                names.imports = owner
                    .imports
                    .or_else(|| names.enclosing().and_then(|(_, parent)| parent.imports));
                checker.lexical_parent = Some((depth, names));
                checker.control.parent = LoopParent::Definition {
                    depth,
                    enclosing_loop: owner.enclosing_loop,
                };
            }
            checker.frames = frames;
            checker.for_names = options.for_names;
            checker.signature = Some(input.signature);
            checker.procedure = if options.insertion.is_none() {
                Some(input)
            } else {
                self.procedure
            };
            if let Some((source, mode)) = options.insertion {
                let destination = source.destination;
                checker.control.hooks = source.hooks;
                if matches!(destination, InsertDestination::Insertion)
                    && let jai_ir::FragmentOrigin::InsertCode { capture, .. } =
                        input.fragment.origin()
                {
                    checker.lexical_capture = checker
                        .frames
                        .iter()
                        .rev()
                        .position(|f| f.fragment == capture.fragment)
                        .and_then(|i| u8::try_from(i + 1).ok());
                }
                let mut parent = match destination {
                    InsertDestination::Insertion => Some(1),
                    InsertDestination::Target(_) => None,
                    InsertDestination::Anchored(_) if source.locals.is_none() => None,
                    InsertDestination::Anchored(_) => checker
                        .frames
                        .iter()
                        .rev()
                        .position(|frame| {
                            source
                                .locals
                                .is_some_and(|(owner, _)| frame.fragment == owner)
                        })
                        .map(|pos| {
                            u8::try_from(pos + 1)
                                .map_err(|_| invalid(site, "insertion nesting too deep"))
                        })
                        .transpose()?
                        .or(Some(1)),
                };
                // Resolve the actual author even if more iterators intervene.
                // This link drives name escapes, loop transfers and returns.
                if let Some(owner) = source.for_owner
                    && let Some(index) = checker.frames.iter().rposition(|f| f.fragment == owner)
                {
                    let depth = u8::try_from(checker.frames.len() - index)
                        .map_err(|_| invalid(site, "insertion nesting too deep"))?;
                    let (label, _) = checker
                        .frames
                        .get(index + 1)
                        .and_then(|frame| frame.for_names)
                        .ok_or_else(|| invalid(site, "inserted loop body has no iterator"))?;
                    checker.control.parent = LoopParent::ForBody { depth, label };
                    for_author = std::num::NonZeroU8::new(depth);
                    if matches!(destination, InsertDestination::Anchored(_)) {
                        parent = Some(depth);
                    }
                    checker.for_names = checker.frames[index].for_names;
                } else {
                    checker.control.parent = LoopParent::Insertion;
                    if checker.text_splice() {
                        checker.for_names = self.for_names;
                    }
                }
                checker.lexical_parent = parent.map(|depth| {
                    let frame = checker.frames[checker.frames.len() - usize::from(depth)];
                    (depth, frame.draft.names())
                });
                checker.bind_caller_names();
                let bindings = checker.bind_capture(source);
                bindings.and_then(|()| match mode {
                    InsertionCheck::Prefix(root, projection) => {
                        checker.project_splice(root, projection).map(|()| None)
                    },
                    InsertionCheck::Source(_, operand, mut entries, raw) => {
                        match input.fragment.root() {
                            // The surrounding expression owns conversion. An address or
                            // assignment needs the unconverted storage of this root.
                            FragmentRoot::Expression(id) => {
                                // Unlike a statement expansion, a splice can return
                                // deferred conversion evidence to its enclosing trial.
                                checker.folds = self.folds.take();
                                let result = checker.splice_operand(
                                    id,
                                    operand,
                                    &mut entries,
                                    raw,
                                    (self.fragment.file(), site),
                                );
                                self.folds = checker.folds.take();
                                result.map(Some)
                            },
                            root => checker.check_root(root),
                        }
                    },
                })
            } else {
                checker.bind_caller_names();
                checker
                    .bind_procedure_names(input.params)
                    .and_then(|()| checker.check_root(input.fragment.root()))
                    .map(|_| None)
            }
        };
        self.draft.bypasses.extend(draft.take_bypasses());
        self.draft
            .captured_constants
            .append(&mut draft.captured_constants);
        if let Some(admission) = draft.take_local_admission() {
            self.draft.local_admission = Some(admission);
        }
        // An inserted expression can itself stop after consuming a value.
        // Transfer its reads before dropping the child, never its bindings.
        if self.track_inputs
            && matches!(
                result,
                Ok(_) | Err(CheckError::Wait(WaitTarget::InferenceInput(..), _))
            )
        {
            let source = if inserting {
                InlineSource::Insert
            } else if options.for_names.is_some() {
                InlineSource::For(input.proc)
            } else {
                InlineSource::Call(input.proc)
            };
            self.observe_inline(input, source, draft);
        }
        let result = result.map_err(|error| {
            let message = if inserting {
                "inserted here"
            } else {
                "expanded here"
            };
            error.with_inline_site(input.fragment.file(), (self.fragment.file(), site), message)
        })?;
        // A selected hook can declare locals. Honor the child's slot reservations
        // first, but don't expose its names or imports at the replacement site.
        let exports = std::mem::take(&mut draft.pending_exports.log);
        for mut export in exports.iter().copied() {
            if export.depth > 1 {
                export.depth -= 1;
                self.draft.pending_exports.add(export);
            } else if let ExportBinding::Storage(row) = export.binding {
                let slot = self.draft.add_slot(LocalInfo {
                    hidden_at: export.hidden_at,
                    initializer: None,
                    ..row.info
                });
                assert_eq!(slot, row.slot, "enclosing reservation order");
                self.draft.local_values[slot.index()] = row.value;
            }
        }
        if !draft.rows.pending_transfers.is_empty()
            && let Some((id, hooks)) = replacements
        {
            self.check_insert_hooks(id, hooks, &mut draft.rows.pending_transfers)?;
        }
        for export in exports {
            if export.depth == 1 && export.hidden_at.is_none() {
                match export.binding {
                    ExportBinding::Storage(row) => self.draft.bind_slot(row.slot, Some(row.source)),
                    ExportBinding::Procedure(name, def) => self
                        .draft
                        .bind_name(name, LocalName::Procedure(def, ProcOrigin::Captured)),
                }
            }
        }
        if spliced {
            if draft.splice.is_some()
                && let Some(view) = draft.names().own_imports()
            {
                self.enter_import(view);
            }
            draft.splice_into(self.draft);
        }
        Ok((result, for_author))
    }
}

impl<'a> BodyChecker<'a, '_> {
    /// Execute only an authored generator, never an ordinary `#insert f()`.
    /// A distinct instantiated fragment gets its own evaluation; retries reuse it.
    pub(crate) fn insert_generator(
        &mut self,
        id: jai_ir::LocalDirectiveId,
        expected: ExpectedType,
    ) -> Checked<ConstId> {
        use jai_intern::{ProcFlags, ProcSig};
        let directive = self.fragment.directive(id);
        let span = directive.span;
        let kind = if let jai_ir::DirectivePayload::Run { body: Some(_), .. } = directive.payload {
            // Legacy `#insert #run { ... }` has no annotated return slot.
            LocalRunKind::InsertBody(self.pool().intern_proc_sig(&ProcSig {
                flags: ProcFlags::NO_CONTEXT,
                returns: smallvec::smallvec![TypeId::STRING],
                ..Default::default()
            }))
        } else if let Some(expr) = self.fragment.list(directive.arguments).next_back()
            && let ExprView::Procedure { header } = self.fragment.expr(expr)
        {
            let procedure = self.fragment.procedure(header);
            if !procedure.params.is_empty() {
                return Err(invalid(span, "#insert generator cannot take parameters"));
            }
            let signature =
                crate::header::anonymous_procedure(self, procedure, None, false)?.signature;
            let mut sig = self.pool().proc_sig(signature).clone();
            if let ExpectedType::Concrete(ty) = expected
                && sig.returns.as_slice() != [ty]
            {
                return Err(invalid(
                    span,
                    "file insertion generator must return a string",
                ));
            }
            sig.flags.insert(ProcFlags::NO_CONTEXT);
            LocalRunKind::InsertBody(self.pool().intern_proc_sig(&sig))
        } else {
            LocalRunKind::InsertExpression
        };
        let site = jai_ir::DirectiveRef {
            fragment: self.fragment_id,
            id,
        };
        let run = self.local_run_site(site, span, kind, ResultUse::Prefix(1))?;
        match self.run_results(run, span)? {
            [result] => Ok(result.value),
            _ => Err(invalid(
                span,
                "#insert generator must return exactly one string or Code value",
            )),
        }
    }

    pub(crate) fn insertion_source(
        &mut self,
        id: jai_ir::LocalDirectiveId,
    ) -> Checked<(FragmentId, InsertionSource<'a>)> {
        self.insertion_source_at(id, self.splice_position(id))
    }

    fn insertion_source_at(
        &mut self,
        id: jai_ir::LocalDirectiveId,
        position: Option<ScopeId>,
    ) -> Checked<(FragmentId, InsertionSource<'a>)> {
        use jai_intern::ConstView;
        use jai_ir::{DirectiveKind, DirectivePayload, InsertScope, InsertValue};
        let directive = self.fragment.directive(id);
        let span = directive.span;
        let site = jai_ir::DirectiveRef {
            fragment: self.fragment_id,
            id,
        };
        let DirectivePayload::Insert { value, scope, .. } = directive.payload else {
            return Err(invalid(span, "missing #insert operand"));
        };
        // A scope argument is a Code value, never an implicit quotation. Check
        // it in the requesting frame before demanding the insertion generator.
        let scope = match scope.map_err(|range| {
            invalid(
                range,
                "expected one #insert scope modifier: scope() or scope(code)",
            )
        })? {
            InsertScope::Operand => Some(InsertScope::Operand),
            InsertScope::Insertion => Some(InsertScope::Insertion),
            InsertScope::Target(expr) => {
                let target = self.check_static(expr, ExpectedType::None)?;
                match target.known().map(|id| self.pool().const_view(id)) {
                    Some(ConstView::Code(code)) => Some(InsertScope::Target(code)),
                    Some(ConstView::Null) if target.ty == TypeId::CODE => None,
                    _ => {
                        return Err(invalid(
                            self.fragment.expr_span(expr),
                            "#insert scope target must be a constant Code value",
                        ));
                    },
                }
            },
        };
        let value = match value {
            InsertValue::Generator | InsertValue::Procedure => {
                self.insert_generator(id, ExpectedType::None)?
            },
            InsertValue::Expression(Some(_)) if directive.kind == DirectiveKind::RunAndInsert => {
                self.insert_generator(id, ExpectedType::None)?
            },
            InsertValue::Expression(Some(expr)) => match self.fragment.expr(expr) {
                ExprView::Directive { directive }
                    if self.fragment.directive(directive).kind == DirectiveKind::Run =>
                {
                    self.insert_generator(directive, ExpectedType::None)?
                },
                _ => self
                    .check_static(expr, ExpectedType::None)?
                    .known()
                    .ok_or_else(|| invalid(span, "#insert operand is not a constant"))?,
            },
            _ => return Err(invalid(span, "missing #insert operand")),
        };
        let operand = match self.pool().const_view(value) {
            ConstView::Code(code) => InsertOperand::Code(code),
            ConstView::Bytes(_) | ConstView::String(_) => InsertOperand::Text(value),
            _ => return Err(invalid(span, "#insert needs a string or Code value")),
        };
        let scope = match scope {
            Some(scope) => scope,
            // An absent Code target has no scope to donate. Use the operand's
            // own origin as an explicit target: ordinary insertion could fall
            // back to names visible only at the insertion site.
            None => match operand {
                InsertOperand::Code(code) => InsertScope::Target(code),
                InsertOperand::Text(_) => {
                    return Err(invalid(
                        span,
                        "a null #insert scope target requires a Code operand with a lexical origin",
                    ));
                },
            },
        };
        let fragment = self.fact(
            span,
            self.world.insertion(InsertRequest {
                site,
                insertion_scope: position.unwrap_or_else(|| self.lexical_scope()),
                operand,
                scope,
            }),
        )?;
        let source = self
            .world
            .insert_fragment(fragment)
            .ok_or_else(|| invalid(span, "inserted source was not admitted"))?;
        Ok((fragment, source))
    }

    fn insertion_input(
        &self,
        fragment_id: FragmentId,
        source: &InsertionSource<'a>,
    ) -> BodyInput<'a> {
        let signature = self
            .signature
            .unwrap_or_else(|| self.pool().intern_proc_sig(&jai_intern::ProcSig::default()));
        let proc = self
            .consumer
            .enclosing_procedure()
            .unwrap_or_else(|| ProcId::from_u32(0));
        BodyInput {
            proc,
            revision: 0,
            fragment_id,
            fragment: source.fragment,
            scope: source.scope,
            signature,
            params: &[],
            results: &[],
        }
    }

    pub(super) fn project_insertion(
        &mut self,
        id: jai_ir::LocalDirectiveId,
        position: Option<ScopeId>,
        projection: &mut blocks::Projection,
    ) -> Checked<()> {
        let (fragment_id, source) = self.insertion_source_at(id, position)?;
        let Some(root) = source.fragment.statement_splice() else {
            return Ok(());
        };
        self.inline_draft(
            self.insertion_input(fragment_id, &source),
            source.scope,
            self.fragment.directive(id).span,
            InlineOptions {
                insertion: Some((&source, InsertionCheck::Prefix(root, projection))),
                ..InlineOptions::default()
            },
            &mut BodyDraft::default(),
        )?;
        Ok(())
    }

    pub(super) fn check_insertion(
        &mut self,
        id: jai_ir::LocalDirectiveId,
        operand: Operand,
        entries: &mut EntryPass<'_>,
        raw: Option<&mut Option<Val>>,
    ) -> Checked<Val> {
        let (fragment_id, source) = self.insertion_source(id)?;
        let input = self.insertion_input(fragment_id, &source);
        let at = (self.fragment.file(), self.fragment.directive(id).span);
        let InlineResult {
            body,
            value,
            for_author,
        } = entries.inserted(at, |pass| {
            self.check_inline(input, source.scope, at.1, InlineOptions {
                insertion: Some((&source, InsertionCheck::Source(id, operand, pass, raw))),
                ..InlineOptions::default()
            })
        })?;
        self.draft.rows.insertions.push((id, CheckedInsertion {
            for_author,
            body: Box::new(body),
        }));
        Ok(value.unwrap_or_else(Val::effect))
    }

    fn check_insert_hooks(
        &mut self,
        id: jai_ir::LocalDirectiveId,
        hooks: InsertHooks,
        pending: &mut Vec<((), PendingTransfer)>,
    ) -> Checked<()> {
        use DirectiveInsertOptionKind as K;

        // The lowerer runs a replacement as a scoped statement in this
        // frame, with hook dispatch disabled. Publish its facts here too.
        let inherited = std::mem::take(&mut self.control.hooks);
        let result = [
            (K::BreakReplacement, hooks.on_break),
            (K::ContinueReplacement, hooks.on_continue),
            (K::RemoveReplacement, hooks.on_remove),
        ]
        .into_iter()
        .try_for_each(|(kind, hook)| {
            let Some(hook) = hook else {
                return Ok(());
            };
            // One body check supplies every transfer that selected this hook.
            // Leave ancestor transfers for the insertion that owns them.
            let before = pending.len();
            pending.retain(|&(_, selected)| selected != PendingTransfer::Hook(hook));
            if pending.len() == before {
                return Ok(());
            }
            let stmt = self.fragment.insert_hook_body(id, kind).filter(|stmt| {
                hook.body.fragment == self.fragment_id && hook.body.index == stmt.to_u32()
            });
            let stmt = stmt.ok_or_else(|| {
                invalid(
                    self.fragment.directive(id).span,
                    "insertion hook has no matching body in the enclosing frame",
                )
            })?;
            self.nested(Some(stmt))
        });
        self.control.hooks = inherited;
        result
    }
}
