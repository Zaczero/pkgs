//! Select expansion inputs once, after speculative rows have committed. An
//! operand is live if a demanded formal or default needs its value, or if it
//! initializes storage used elsewhere. Reads inside it have the same gate.

use jai_core::RawBitSet;
use jai_ir::{EvalPhase, ExprView, Fragment, FragmentRoot, FrameNode};
use rustc_hash::FxHashMap;

mod context;
mod paths;
mod transfers;

use context::Contexts;
use paths::{Assertion, Operand, Paths};
use transfers::{ClosedArm, Exit, ExitKind, Transfers};

use super::*;
use crate::CheckWorld;

type Point = (usize, Scope);

jai_core::define_index!(
    /// One delayed statement within its registration frame.
    struct DeferredId, unordered
);

#[derive(Clone, Copy)]
struct Deferred {
    registration: Scope,
    depth: u8,
}

/// The graph starts with unconditional execution at node zero. Regions
/// distinguish *where* execution is possible from *whether* it is needed:
/// selecting an argument cannot make a short-circuited path execute.
#[derive(Default, Clone, Copy)]
struct Scope {
    gate: usize,
    region: usize,
    // Keep the reverse ordinal even after a transfer: a live caller may
    // still ask which return bypassed an exported declaration.
    order: usize,
    // The pop owner and deferred body are independent of name lookup.
    end: usize,
    deferred: Option<DeferredId>,
    path: Path,
}

#[derive(Default, Clone, Copy, PartialEq, Eq)]
enum Path {
    #[default]
    Skipped,
    Possible,
    AfterExit,
}

impl Scope {
    fn reachable(&self) -> bool {
        self.path == Path::Possible
    }
}

#[derive(Clone, Copy)]
enum Guard {
    Conditional,
    // Arm regions are children of a pair or switch. Each contiguous
    // #through chain has one entry for exclusivity, not for coverage:
    // each label can still be entered directly.
    Arm { first: usize },
    Pair,
    Switch { end: usize, alternatives: usize },
    // The condition must execute iff this assertion survived compile-time
    // selection. Other details are conditional on its failure.
    Assertion(usize),
    Failure(usize),
}

struct Region {
    parent: usize,
    guard: Guard,
}

// One structural visit, starting after any one-shot iteration source
// and ending after the body cleanups. While conditions are inside it.
enum Destination {
    Loop { first: usize, latch: Scope },
    Switch { end: usize },
}

#[derive(Default)]
struct Graph {
    edges: Vec<SmallVec<[usize; 2]>>,
    regions: Vec<Region>,
    // Sparse physical targets for transfers crossing frame boundaries.
    destinations: FxHashMap<(usize, LocalStmtId), Destination>,
    closed: FxHashMap<usize, ClosedArm>,
}

impl Graph {
    fn nodes(&mut self, count: usize) -> usize {
        let first = self.edges.len();
        self.edges.resize_with(first + count, SmallVec::new);
        first
    }

    fn region(&mut self, parent: usize, guard: Guard) -> usize {
        self.regions.push(Region { parent, guard });
        self.regions.len() - 1
    }

    fn contains(&self, parent: usize, mut child: usize) -> bool {
        while child > parent {
            child = self.regions[child].parent;
        }
        child == parent
    }

    fn covers_read(&self, producer: Scope, read: Scope, live: &RawBitSet) -> bool {
        if !producer.reachable() {
            return false;
        }
        let mut region = producer.region;
        while !self.contains(region, read.region) {
            // An enabled assertion always evaluates its condition, even
            // when no other operation in its failure path executes.
            if !matches!(self.regions[region].guard, Guard::Assertion(node) if live.contains(node))
            {
                return false;
            }
            region = self.regions[region].parent;
        }
        true
    }

    fn reachable(&self, mut pending: Vec<usize>) -> RawBitSet {
        let mut live = RawBitSet::new();
        self.mark(&mut pending, &mut live);
        live
    }

    fn mark(&self, pending: &mut Vec<usize>, live: &mut RawBitSet) {
        while let Some(node) = pending.pop() {
            if live.insert(node) {
                pending.extend(self.edges[node].iter().copied());
            }
        }
    }
}

/// A formal needs its converted argument(s); a recipe needs earlier fixed
/// values, not necessarily the corresponding formal storage. Distinguish
/// these from executing just one element of an otherwise unused pack.
#[derive(Clone, Copy)]
struct Inputs {
    formals: usize,
    values: usize,
    effects: usize,
}

impl Graph {
    fn inputs(&mut self, world: &dyn CheckWorld, call: &ResolvedCall, assertion: bool) -> Inputs {
        let signature = world.pool().proc_sig(call.signature);
        let formals =
            self.nodes(signature.params.len() + usize::from(signature.pack_index().is_some()));
        let values = self.nodes(call.args.len());
        let effects = self.nodes(call.args.len());
        for (i, arg) in call.args.iter().enumerate() {
            self.edges[formals + signature.formal_index(i)].push(values + i);
            self.edges[values + i].push(effects + i);
            if assertion && i != 0 {
                // A folded condition can disappear from the checked body;
                // live failure details still need a gate at the call site.
                self.edges[values + i].push(values);
            }
            if let ArgSource::DefaultProcedure { proc, .. } = arg.source {
                for &input in world.default_inputs(proc) {
                    self.edges[values + i].push(values + input as usize);
                }
            }
        }
        Inputs {
            formals,
            values,
            effects,
        }
    }
}

struct Selection<'a> {
    nodes: Inputs,
    formals: &'a mut RawBitSet,
    arguments: &'a mut SmallVec<[ArgumentDemand; 8]>,
    count: usize,
}

impl Selection<'_> {
    fn publish(self, live: &RawBitSet) {
        let Inputs {
            formals,
            values,
            effects,
        } = self.nodes;
        for node in formals..values {
            if live.contains(node) {
                self.formals.insert(node - formals);
            }
        }
        for i in 0..self.count {
            self.arguments.push(if live.contains(values + i) {
                ArgumentDemand::Value
            } else if live.contains(effects + i) {
                ArgumentDemand::Effect
            } else {
                ArgumentDemand::Skip
            });
        }
    }
}

struct Frame<'a> {
    ir: &'a Fragment,
    invocation: (usize, Scope),
    parent: usize,
    formals: Option<usize>,
    locals: &'a IndexVec<LocalSlotId, LocalInfo>,
    context: &'a mut bool,
    controls: &'a mut Vec<(LocalStmtId, CheckedControl)>,
    deferred: IndexVec<DeferredId, Deferred>,
}

/// A result recipe may execute under a suspended lexical parent. At each
/// step keep the actual invocation point in that parent. An inserted list
/// hands off its top-level cleanups rather than closing its own scope.
fn pop_owner(frames: &[Frame<'_>], mut at: Point, depth: u8) -> Point {
    for _ in 0..depth {
        let parent = frames[at.0].parent;
        while at.0 != parent {
            at = frames[at.0].invocation;
        }
    }
    while at.0 != 0 && at.1.end == 1 && frames[at.0].ir.statement_splice().is_some() {
        at = frames[at.0].invocation;
    }
    at
}

type Location = (jai_base::FileId, jai_base::TextRange);

pub(crate) enum SelectionError {
    MissingContext {
        at: Location,
        operation: &'static str,
    },
    Conditional {
        read: Location,
        declaration: Location,
    },
    EarlyReturn {
        read: Location,
        declaration: Location,
    },
}

impl Frame<'_> {
    fn location(&self, site: FrameNode) -> Location {
        let span = match site {
            FrameNode::Expr(id) => self.ir.expr_span(id),
            FrameNode::Stmt(id) => self.ir.stmt_span(id),
            FrameNode::Decl(id) => self
                .ir
                .syntax_span(self.ir.declaration(id).syntax)
                .unwrap_or_else(|| self.ir.span()),
            FrameNode::Directive(_) => unreachable!("checked storage or context reference"),
        };
        (self.ir.file(), span)
    }
}

struct Visit<'a> {
    body: &'a mut CheckedBody,
    entry: Scope,
    caller: usize,
    parent: usize,
    inputs: Option<Inputs>,
    result: Option<LocalExprId>,
}

impl CheckedBody {
    /// Storage roots used at runtime, excluding type-only queries.
    fn local_references(&self) -> impl Iterator<Item = (FrameNode, OuterLocal)> + '_ {
        use FrameNode::{Expr, Stmt};
        let bindings = self.bindings.iter().filter_map(|&(id, binding)| {
            let local = match binding {
                Binding::Local(slot) => OuterLocal { depth: 0, slot },
                Binding::OuterLocal { depth, slot } => OuterLocal { depth, slot },
                _ => return None,
            };
            Some((Expr(id), local))
        });
        bindings
            .chain(self.assemblies.iter().flat_map(|(id, asm)| {
                asm.bindings().iter().filter_map(move |b| {
                    let AsmBindingSource::Local(slot) = b.source else {
                        return None;
                    };
                    Some((Stmt(*id), OuterLocal { depth: 0, slot }))
                })
            }))
            .chain(self.places.iter().filter_map(|(id, place)| match place {
                Place::LocalProjection {
                    base,
                    evaluated: true,
                    ..
                } => Some((Expr(*id), *base)),
                _ => None,
            }))
    }

    // A reference can precede its declaration in this traversal. Retain
    // unresolved root uses only for slots actually targeted by descendants,
    // not every local read in a procedure containing one expansion. Return
    // recipes can skip structural ancestors on their way to the lexical root.
    fn root_exports(&self) -> (RawBitSet, bool) {
        let mut paths = false;
        let mut slots = RawBitSet::new();
        let mut pending = SmallVec::<[(&CheckedBody, usize); 4]>::new();
        pending.push((self, 0));
        while let Some((body, depth)) = pending.pop() {
            // An intermediate frame can own a binding exported by a
            // descendant even if nothing escapes to the root itself.
            paths |= !body.outer_declarations.is_empty() || body.has_push();
            for &(_, target) in &body.outer_declarations {
                if usize::from(target.depth) == depth {
                    slots.insert(target.slot.index());
                }
            }
            pending.extend(
                body.children()
                    .map(|child| (child.body, depth + 1 - usize::from(child.skip))),
            );
        }
        (slots, paths)
    }

    fn has_push(&self) -> bool {
        self.controls
            .iter()
            .any(|(_, op)| matches!(op, CheckedControl::PushContext { .. }))
    }

    pub(crate) fn publish_expansion_inputs(
        &mut self,
        world: &dyn CheckWorld,
        root: &Fragment,
        ambient: bool,
    ) -> Result<(), SelectionError> {
        use FrameNode::{Directive, Expr, Stmt};
        let recipe = matches!(root.root(), FragmentRoot::Expression(_));
        let count = self
            .locals
            .iter()
            .take_while(|local| local.parameter.is_some())
            .count();
        // Ordinary procedures without inline children or pushes have no
        // gated bindings. Missing inputs and recipes still need a path
        // proof when a known dead branch can remove a Context use.
        if self.children().next().is_none()
            && !self.has_push()
            && ((ambient && !recipe) || self.context_uses.is_empty())
        {
            self.requires_context = !std::mem::take(&mut self.context_uses.0).is_empty();
            if recipe && count != 0 {
                let mut live = RawBitSet::new();
                for (_, reference) in self.local_references() {
                    if reference.depth == 0 && reference.slot.index() < count {
                        live.insert(reference.slot.index());
                    }
                }
                self.parameter_reads = (0..count)
                    .filter(|&i| live.contains(i))
                    .map(|i| i as u32)
                    .collect();
            }
            return Ok(());
        }
        let mut graph = Graph::default();
        graph.nodes(1);
        graph.region(0, Guard::Conditional);
        let parameters = graph.nodes(if recipe { count } else { 0 });
        let mut selections = Vec::new();
        let mut exits = Vec::new();
        let mut frames = Vec::<Frame<'_>>::new();
        let (root_exports, escapes) = self.root_exports();
        let paths = escapes || recipe || !ambient;
        let mut aliases = FxHashMap::default();
        let mut producers = FxHashMap::default();
        let mut uses = Vec::new();
        let mut contexts = Contexts::default();
        let mut assertions = Vec::new();
        let mut reservations = Vec::new();
        let mut pending = vec![Visit {
            body: &mut *self,
            entry: Scope {
                path: Path::Possible,
                ..Default::default()
            },
            caller: 0,
            parent: 0,
            inputs: None,
            result: None,
        }];
        while let Some(Visit {
            body,
            entry,
            caller,
            parent,
            inputs,
            result,
        }) = pending.pop()
        {
            let frame = frames.len();
            let ir = if frame == 0 {
                root
            } else {
                world
                    .signature_fragment(body.fragment)
                    .or_else(|| world.expansion_source(body.fragment).map(|s| s.fragment))
                    .or_else(|| world.insert_fragment(body.fragment).map(|s| s.fragment))
                    .expect("checked inline fragment")
            };
            let mut plans = Vec::new();
            let mut operands = FxHashMap::default();
            let calls = body
                .expansions
                .iter()
                .map(|(expr, _)| body.calls.last_for(*expr).expect("checked expansion"))
                .chain(body.for_expansions.iter().map(|(_, row)| &row.call));
            for call in calls {
                let assertion = Assertion::of(world, body, call);
                let nodes = graph.inputs(world, call, assertion.is_some());
                for (i, arg) in call.args.iter().enumerate() {
                    if let ArgSource::Actual(expr) | ArgSource::Address(expr) = arg.source {
                        operands.insert(expr, Operand {
                            gate: nodes.effects + i,
                            assertion: assertion.map(|guard| (nodes.values, guard)),
                        });
                    }
                }
                plans.push((nodes, assertion));
            }
            let Paths {
                sites,
                deferred,
                fallback,
            } = if body.children().next().is_some()
                || paths && !body.context_uses.is_empty()
                || !body.outer_declarations.is_empty()
                // A leaf reader can activate a sibling's exported storage.
                || escapes && frame != 0 && body.local_references().any(|(_, slot)| slot.depth != 0)
                || body.controls.iter().any(|(_, op)| {
                    matches!(
                        op,
                        CheckedControl::PushContext { .. }
                            | CheckedControl::ExpandReturn(1..)
                            | CheckedControl::LoopTransfer { .. }
                    )
                }) {
                graph.scopes(
                    ir, frame, result, entry, &operands, body, &plans, world, paths,
                )
            } else {
                Paths::sparse(entry)
            };
            let owner = |site| sites.get(&site).copied().unwrap_or(fallback);
            let ancestor = |depth: u8| {
                (0..depth).fold(frame, |index, _| {
                    if index == frame {
                        parent
                    } else {
                        frames[index].parent
                    }
                })
            };
            let formals = inputs.map(|nodes| nodes.formals);
            // Match lowering's recursive `local` -> `outer_local`. Parents
            // have already collapsed their own aliases. A splice can forward
            // a nested export through any number of frames without itself
            // owning an initializer, so only real definitions supply a gate.
            if !body.outer_declarations.is_empty() {
                for &(slot, target) in &body.outer_declarations {
                    let destination = (ancestor(target.depth), target.slot);
                    let storage = aliases.get(&destination).copied().unwrap_or(destination);
                    aliases.insert((frame, slot), storage);
                }
                let mut declare = |site, slot| {
                    if let Some(&storage) = aliases.get(&(frame, slot)) {
                        producers.insert(storage, (frame, site, owner(site)));
                    }
                };
                for (id, slots) in &body.declarations {
                    for &slot in slots {
                        declare(FrameNode::Decl(*id), slot);
                    }
                }
                for (id, plan) in &body.multi_declarations {
                    for output in &plan.outputs {
                        if let MultiOutput::Store {
                            target: MultiTarget::Local(slot),
                            ..
                        } = output
                        {
                            declare(FrameNode::Decl(*id), *slot);
                        }
                    }
                }
                for &(id, slot) in &body.anonymous_locals {
                    declare(Stmt(id), slot);
                }
                for &(id, control) in &body.controls {
                    if let CheckedControl::For(plan) = control
                        && let jai_ir::StmtView::For(row) = ir.stmt(id)
                    {
                        let site = Stmt(row.body.unwrap_or(id));
                        declare(site, plan.value_slot);
                        if let CheckedForKind::Indexed { index_slot, .. } = plan.kind {
                            declare(site, index_slot);
                        }
                    }
                }
            }
            if frame != 0 || recipe || !root_exports.is_empty() {
                for (site, reference) in body.local_references() {
                    let addressed = (ancestor(reference.depth), reference.slot);
                    let (at, slot) = aliases.get(&addressed).copied().unwrap_or(addressed);
                    // A checked use of a formal, even in an ordinary runtime
                    // branch, selects its actual at entry, unlike a #if. The
                    // formal is in this frame or a lexical ancestor, so its
                    // gate is already known and dominates the reference.
                    let (base, locals) = if at == frame {
                        (formals, &body.locals)
                    } else {
                        (frames[at].formals, frames[at].locals)
                    };
                    if let Some(base) = base
                        && let Some(formal) = locals[slot].parameter
                    {
                        graph.edges[owner(site).gate].push(base + formal.index());
                    } else if recipe && at == 0 && slot.index() < count {
                        graph.edges[owner(site).gate].push(parameters + slot.index());
                    } else if paths && (at != 0 || root_exports.contains(slot.index())) {
                        let scope = owner(site);
                        if scope.reachable() {
                            uses.push((frame, site, scope, (at, slot)));
                        }
                    }
                }
            }
            for (id, operation) in std::mem::take(&mut body.context_uses.0) {
                let site = Expr(id);
                contexts.read((frame, owner(site)), site, operation);
            }
            let mut gates = SmallVec::<[_; 2]>::new();
            for (index, (id, control)) in body.controls.iter().enumerate() {
                if matches!(
                    control,
                    CheckedControl::Remove { .. }
                        | CheckedControl::PushContext { depth: 1.., .. }
                        | CheckedControl::ExpandDefer { cycle: Some(_), .. }
                ) {
                    let scope = owner(Stmt(*id));
                    if !scope.reachable() || scope.gate != 0 {
                        gates.push((index, scope.reachable().then_some(scope.gate)));
                    }
                }
                match *control {
                    CheckedControl::ExpandReturn(depth) if paths => {
                        let scope = owner(Stmt(*id));
                        exits.push(Exit {
                            kind: ExitKind::Return,
                            target: ancestor(depth),
                            at: (frame, scope),
                        });
                    },
                    CheckedControl::LoopTransfer { depth, target } if paths => {
                        let scope = owner(Stmt(*id));
                        if !scope.reachable() {
                            continue;
                        }
                        let destination = ancestor(depth);
                        let end = match graph.destinations[&(destination, target)] {
                            Destination::Loop { latch, .. } => latch.order,
                            Destination::Switch { end } => end,
                        };
                        exits.push(Exit {
                            target: destination,
                            at: (frame, scope),
                            kind: ExitKind::Branch {
                                end,
                                advance: matches!(ir.stmt(*id), jai_ir::StmtView::Continue { .. }),
                            },
                        });
                    },
                    _ => {},
                }
                if let CheckedControl::PushContext {
                    source,
                    depth,
                    cycle,
                } = *control
                {
                    let site = Stmt(*id);
                    contexts.push((frame, owner(site)), depth, source, index, cycle.is_some());
                }
            }
            for (id, plan) in &mut body.return_plans.0 {
                let parent = ancestor(body.controls.return_depth(*id));
                for row in &mut plan.defaults {
                    pending.push(Visit {
                        body: &mut row.body,
                        caller: frame,
                        parent,
                        entry: owner(Stmt(*id)),
                        inputs: None,
                        result: Some(row.expr),
                    });
                }
            }
            if !gates.is_empty() {
                reservations.push((frame, gates));
            }
            for (id, row) in &mut body.insertions.0 {
                pending.push(Visit {
                    body: &mut row.body,
                    caller: frame,
                    parent: frame,
                    entry: owner(Directive(*id)),
                    inputs: None,
                    result: None,
                });
            }
            let calls = &body.calls;
            let expansions = body
                .expansions
                .0
                .iter_mut()
                .map(|(id, row)| {
                    (
                        Expr(*id),
                        calls.last_for(*id).expect("checked expansion"),
                        row,
                    )
                })
                .chain(
                    body.for_expansions
                        .0
                        .iter_mut()
                        .map(|(id, row)| (Stmt(*id), &row.call, &mut row.expansion)),
                );
            for ((site, call, row), (nodes, assertion)) in expansions.zip(plans) {
                row.assertion = assertion.is_some();
                let child = owner(site);
                if paths && row.assertion {
                    assertions.push(child.gate);
                }
                // A live recipe can itself select an otherwise dead actual.
                // Journal that edge before computing the transitive closure.
                for (i, arg) in call.args.iter().enumerate() {
                    if let ArgSource::DefaultProcedure { signature, .. } = arg.source
                        && world.pool().proc_sig(signature).has_context()
                    {
                        let scope = Scope {
                            gate: nodes.values + i,
                            ..child
                        };
                        contexts.read((frame, scope), site, "this default argument");
                    }
                }
                selections.push(Selection {
                    nodes,
                    formals: &mut row.live_formals,
                    arguments: &mut row.arguments,
                    count: call.args.len(),
                });
                pending.push(Visit {
                    body: &mut row.body,
                    caller: frame,
                    parent: frame,
                    entry: child,
                    inputs: Some(nodes),
                    result: None,
                });
            }
            frames.push(Frame {
                ir,
                invocation: (caller, entry),
                parent,
                formals,
                locals: &body.locals,
                context: &mut body.requires_context,
                controls: &mut body.controls.0,
                deferred,
            });
        }
        // Sibling references can precede their producer in the traversal. An
        // unreachable cycle (e.g. a declaration used by its own operand) is
        // not an evaluation root. Demand the defining invocation even if
        // it exits early, but never activate a statically skipped branch.
        for &(_, _, scope, key) in &uses {
            if let Some(&(_, _, producer)) = producers.get(&key)
                && producer.path != Path::Skipped
            {
                graph.edges[scope.gate].push(producer.gate);
            }
        }
        let (live, transfers) = contexts.close(&mut graph, &frames, &exits, assertions);
        for (frame, site, scope, key) in uses {
            if let Some(&(writer, origin, producer)) = producers.get(&key)
                && live.contains(scope.gate)
            {
                if producer.path != Path::Skipped
                    && transfers.bypasses((writer, producer), (frame, scope), None)
                {
                    return Err(SelectionError::EarlyReturn {
                        read: frames[frame].location(site),
                        declaration: frames[writer].location(origin),
                    });
                }
                if !graph.covers_read(producer, scope, &live) {
                    return Err(SelectionError::Conditional {
                        read: frames[frame].location(site),
                        declaration: frames[writer].location(origin),
                    });
                }
            }
        }
        // Preserve checked child frames (e.g. diagnostic and type dependencies)
        // without planning caller storage for controls that won't execute.
        contexts.publish(&live, &mut frames, ambient)?;
        for (frame, gates) in reservations {
            let mut gates = gates.into_iter().peekable();
            let mut index = 0;
            frames[frame].controls.retain(|_| {
                let gated = gates.next_if(|&(i, _)| i == index);
                index += 1;
                gated.is_none_or(|(_, node)| node.is_some_and(|gate| live.contains(gate)))
            });
        }
        for selection in selections {
            selection.publish(&live);
        }
        for index in (1..frames.len()).rev() {
            if *frames[index].context {
                let parent = frames[index].parent;
                *frames[parent].context = true;
            }
        }
        if recipe {
            self.parameter_reads = (0..count)
                .filter(|&i| live.contains(parameters + i))
                .map(|i| i as u32)
                .collect();
        }
        Ok(())
    }
}
