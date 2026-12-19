//! A return to an expansion resumes execution in its caller. A declaration
//! after that return is available locally but not through the continuation.
//! Index selected transfers by their target, not by their lexical origin.

use super::*;

#[derive(Clone, Copy)]
pub(super) struct Exit {
    pub(super) target: usize,
    pub(super) at: Point,
    pub(super) kind: ExitKind,
}

#[derive(Clone, Copy)]
pub(super) enum ExitKind {
    Return,
    // Reverse ordinal of the target loop. An exit from a nested loop
    // doesn't trigger cleanup of the surrounding scope.
    Branch { end: usize, advance: bool },
}

// A closed arm cannot reach the continuation in its own frame by normal
// execution. A break can bypass a return, but only for preceding producers.
// A return resumes in the caller, so never prune its caller's reads here.
pub(super) struct ClosedArm {
    frame: usize,
    end: usize,
    branches: SmallVec<[Branch; 1]>,
}

// A break resumes after its target; a continue reaches its latch.
struct Branch {
    at: usize,
    end: usize,
    advance: bool,
}

fn project(frames: &[Frame<'_>], frame: usize, mut site: Point) -> Option<Scope> {
    while site.0 > frame {
        site = frames[site.0].invocation;
    }
    (site.0 == frame).then_some(site.1)
}

impl ClosedArm {
    pub(super) fn excludes(&self, frames: &[Frame<'_>], producer: Point, read: Point) -> bool {
        let Some(reader) = project(frames, self.frame, read) else {
            return false;
        };
        if reader.deferred.is_some() || reader.order > self.end {
            return false;
        }
        let Some(writer) = project(frames, self.frame, producer) else {
            return false;
        };
        !self.branches.iter().any(|b| {
            writer.order >= b.at && (reader.order < b.end || reader.order == b.end && b.advance)
        })
    }
}

impl Graph {
    pub(super) fn close_arm(&mut self, frame: usize, region: usize, end: usize) {
        self.closed.insert(region, ClosedArm {
            frame,
            end,
            branches: SmallVec::new(),
        });
    }

    pub(super) fn branch_continuations(&mut self, frames: &[Frame<'_>], exits: &[Exit]) {
        if self.closed.is_empty() {
            return;
        }
        for exit in exits {
            let ExitKind::Branch { end, advance } = exit.kind else {
                continue;
            };
            if exit.target == 0 || !exit.at.1.reachable() {
                continue;
            }
            let Some(site) = project(frames, exit.target, exit.at) else {
                continue;
            };
            let mut region = site.region;
            while region != 0 {
                let root = self.arm_start(region);
                if let Some(arm) = self.closed.get_mut(&root)
                    && arm.frame == exit.target
                    && end <= arm.end
                {
                    let order = if site.deferred.is_some() {
                        0
                    } else {
                        site.order
                    };
                    arm.branches.push(Branch {
                        at: order,
                        end,
                        advance,
                    });
                }
                region = self.regions[region].parent;
            }
        }
    }
}

type Sequence = (usize, Option<DeferredId>);

#[derive(Default)]
struct Prefixes {
    sequences: FxHashMap<Sequence, Vec<Interruption>>,
    // A selected transfer can leave a case without taking its #through.
    interrupted_arms: RawBitSet,
}

struct Interruption {
    order: usize,
    end: usize,
    region: usize,
}

impl Prefixes {
    fn record(&mut self, graph: &Graph, frames: &[Frame<'_>], exit: Exit) {
        let mut at = exit.at;
        loop {
            let end = match exit.kind {
                ExitKind::Branch { end, .. } if exit.target == at.0 => end,
                _ => 0,
            };
            let mut region = at.1.region;
            while region != frames[at.0].invocation.1.region && region != 0 {
                let parent = graph.regions[region].parent;
                if let Guard::Switch { end: done, .. } = graph.regions[parent].guard
                    && end <= done
                {
                    self.interrupted_arms.insert(region);
                }
                region = parent;
            }
            self.sequences
                .entry((at.0, at.1.deferred))
                .or_default()
                .push(Interruption {
                    order: at.1.order,
                    end,
                    region: at.1.region,
                });
            // Within a cleanup the transfer may skip a later operation
            // there, but it does not run at the registration point.
            if at.0 == exit.target || at.1.deferred.is_some() {
                break;
            }
            at = frames[at.0].invocation;
        }
    }

    fn interrupted(&self, graph: &Graph, before: usize, (frame, scope): Point) -> bool {
        if before <= scope.order {
            return false;
        }
        let Some(cuts) = self.sequences.get(&(frame, scope.deferred)) else {
            return false;
        };
        let first = cuts.partition_point(|cut| cut.order <= scope.order);
        cuts[first..]
            .iter()
            .take_while(|cut| cut.order < before)
            .any(|cut| cut.end <= scope.end && !graph.separate_entries(scope.region, cut.region))
    }
}

// End is the reverse ordinal where the caller resumes, or zero for a
// return from this frame. A read in the frame cannot follow the latter.
struct Cut {
    end: usize,
    at: Point,
}

pub(super) struct Transfers<'a, 'b> {
    frames: &'a [Frame<'b>],
    cuts: FxHashMap<usize, SmallVec<[Cut; 1]>>,
    prefixes: Prefixes,
    // A continue reaches the same loop header as fallthrough, but from a
    // different prefix, after unwinding the iteration-local cleanups.
    advances: FxHashMap<(usize, usize), Vec<Point>>,
}

impl<'a, 'b> Transfers<'a, 'b> {
    pub(super) fn is_empty(&self) -> bool {
        self.prefixes.sequences.is_empty()
    }

    pub(super) fn interrupts_arm(&self, region: usize) -> bool {
        self.prefixes.interrupted_arms.contains(region)
    }

    pub(super) fn advances(&self, (frame, latch): Point) -> &[Point] {
        self.advances
            .get(&(frame, latch.order))
            .map_or(&[], Vec::as_slice)
    }

    pub(super) fn new(
        frames: &'a [Frame<'b>],
        exits: &[Exit],
        live: &RawBitSet,
        context: Option<&Graph>,
    ) -> Self {
        let active = || {
            exits.iter().copied().filter(|exit| {
                let scope = exit.at.1;
                scope.reachable() && live.contains(scope.gate)
            })
        };
        let mut cuts = FxHashMap::<_, SmallVec<[Cut; 1]>>::default();
        let mut prefixes = Prefixes::default();
        let mut advances = FxHashMap::<_, Vec<_>>::default();
        let mut jumps = Vec::new();
        if !exits.is_empty() && frames.iter().any(|f| !f.deferred.is_empty()) {
            for exit in active() {
                if exit.target != exit.at.0 {
                    // A cleanup can replace an outward transfer. Collect
                    // the earlier exits that can start a nested unwind.
                    let mut site = at_execution(frames, exit.target, exit.at, &[]);
                    while site.0 > exit.target {
                        jumps.push((site.0, site.1.order));
                        site = frames[site.0].invocation;
                    }
                }
            }
            jumps.sort_unstable();
        }
        for exit in active() {
            let Exit { target, kind, .. } = exit;
            let at = at_execution(frames, target, exit.at, &jumps);
            if let Some(graph) = context {
                prefixes.record(graph, frames, exit);
                // A transfer in a deferred action interrupts both the action
                // itself and the sequence which drains it. Only the latter
                // can cut off #through or a subsequent caller registration.
                if at.0 != exit.at.0 || at.1.deferred != exit.at.1.deferred {
                    prefixes.record(graph, frames, Exit { at, ..exit });
                }
            }
            let (end, advance) = match kind {
                ExitKind::Branch { end, advance } if context.is_some() => (end, advance),
                ExitKind::Return if target != 0 => (0, false),
                _ => continue,
            };
            if advance {
                advances.entry((target, end)).or_default().push(at);
            }
            let bucket = cuts.entry(target).or_default();
            if context.is_none()
                && let Some(first) = bucket.first_mut()
            {
                // Exported storage alone needs only the earliest return.
                if earlier(frames, at, first.at) {
                    first.at = at;
                }
            } else {
                bucket.push(Cut { end, at });
            }
        }
        for cuts in prefixes.sequences.values_mut() {
            cuts.sort_unstable_by_key(|cut| cut.order);
        }
        for bucket in cuts.values_mut() {
            bucket.sort_unstable_by_key(|cut| cut.end);
        }
        Self {
            frames,
            cuts,
            prefixes,
            advances,
        }
    }

    // A transfer can bypass *both* installations. In that case the older
    // one is still shadowed even though the read needs an outer fallback.
    pub(super) fn separates(&self, graph: &Graph, mut older: Point, mut newer: Point) -> bool {
        while older.0 != newer.0 {
            if older.0 > newer.0 {
                if older.1.deferred.is_some() {
                    return true;
                }
                older = self.frames[older.0].invocation;
            } else {
                if newer.1.deferred.is_some() || self.prefixes.interrupted(graph, usize::MAX, newer)
                {
                    return true;
                }
                newer = self.frames[newer.0].invocation;
            }
        }
        older.1.deferred != newer.1.deferred
            || older.1.order <= newer.1.order
            || self.prefixes.interrupted(graph, older.1.order, newer)
    }

    /// A delayed read can observe a later registration on fallthrough but
    /// not on an earlier transfer. Compare the two in their common execution
    /// sequence. Crossing a deferred boundary projects to registration,
    /// whereas a return *inside* the producing action can skip the push.
    pub(super) fn skips_registration(
        &self,
        graph: &Graph,
        mut producer: Point,
        mut reader: Point,
    ) -> bool {
        if self.prefixes.sequences.is_empty() {
            return false;
        }
        let sequence = |(frame, scope): Point| (frame, scope.deferred.map(DeferredId::index));
        let parent = |(frame, scope): Point| match scope.deferred {
            Some(id) => (frame, self.frames[frame].deferred[id].registration),
            None => self.frames[frame].invocation,
        };
        let mut delayed = false;
        while sequence(producer) != sequence(reader) {
            if sequence(producer) > sequence(reader) {
                if producer.1.deferred.is_some()
                    && self.prefixes.interrupted(graph, usize::MAX, producer)
                {
                    return true;
                }
                producer = parent(producer);
            } else {
                delayed |= reader.1.deferred.is_some();
                reader = parent(reader);
            }
        }
        delayed && self.prefixes.interrupted(graph, reader.1.order, producer)
    }

    /// A jump over the producer matters only if it can resume at the read.
    /// Consider just the crossed continuations in each physical frame. In
    /// particular, neither sibling-local returns nor jumps back into the
    /// reader's loop require scanning unrelated bodies or earlier loops.
    pub(super) fn bypasses(
        &self,
        mut producer: Point,
        mut reader: Point,
        context: Option<&Graph>,
    ) -> bool {
        if self.cuts.is_empty() || !reader.1.reachable() {
            return false;
        }
        let origin = producer;
        loop {
            while reader.0 > producer.0 {
                reader = self.frames[reader.0].invocation;
            }
            if let Some(bucket) = self.cuts.get(&producer.0) {
                let start = if producer.0 == reader.0 {
                    bucket.partition_point(|cut| cut.end <= reader.1.order)
                } else {
                    0
                };
                if bucket[start..]
                    .iter()
                    .take_while(|cut| cut.end < producer.1.order)
                    .any(|cut| {
                        earlier(self.frames, cut.at, origin)
                            && (cut.end == 0 || context.is_some())
                            && !context.is_some_and(|graph| {
                                graph.separate_entries(origin.1.region, cut.at.1.region)
                            })
                    })
                {
                    return true;
                }
            }
            if producer.0 == 0 || (producer.0 == reader.0 && context.is_none()) {
                return false;
            }
            producer = self.frames[producer.0].invocation;
        }
    }
}

// Frame IDs increase on descent. Lift the deeper site to its invocation,
// preserving physical execution order even for result recipes whose lexical
// parent skips frames. Reverse postorder puts operands before their consumer.
pub(super) fn earlier(frames: &[Frame<'_>], mut left: Point, mut right: Point) -> bool {
    while left.0 != right.0 {
        if left.0 > right.0 {
            left = frames[left.0].invocation;
        } else {
            right = frames[right.0].invocation;
        }
    }
    left.1.order > right.1.order
}

// A return nested in an expansion inside a deferred action still runs on
// cleanup. Walk from the statement toward its checked result owner, using
// the outermost delayed boundary that the return crosses.
fn at_execution(
    frames: &[Frame<'_>],
    target: usize,
    mut site: Point,
    jumps: &[(usize, usize)],
) -> Point {
    let mut result = site;
    loop {
        while let Some(id) = site.1.deferred {
            let delayed = frames[site.0].deferred[id];
            site = pop_owner(frames, (site.0, delayed.registration), delayed.depth);
            let cut = jumps.partition_point(|&key| key <= (site.0, site.1.order));
            site.1.order = match jumps[..cut].last() {
                Some(&(frame, jump)) if frame == site.0 => jump.max(site.1.end),
                _ => site.1.end,
            };
            result = site;
        }
        if site.0 <= target {
            return result;
        }
        site = frames[site.0].invocation;
    }
}
