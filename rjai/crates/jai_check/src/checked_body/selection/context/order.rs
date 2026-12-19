//! Project only Context effects into physical order. A checked body keeps
//! its lexical identity while its cleanup executes in another frame. Keep
//! the registration gate on every effect; scheduling is not activation.

use super::*;

#[derive(Clone, Copy)]
enum Cleanup {
    Run(usize),
    Restore(PushId),
    // The following suffix of this owner's stack was registered during
    // one physical iteration. On exit it repeats in the opposite order.
    Slice {
        first: usize,
        header: PushId,
        top: Option<PushId>,
    },
}

#[derive(Clone, Copy)]
enum Event {
    Header(PushId),
    Latch(PushId),
    Read(usize),
    Continue(usize, usize),
    Enter(usize),
    Register(usize, Cleanup),
    Leave { stack: usize, first: usize },
}

impl Event {
    // Default and call-site Context reads precede the expansion body.
    // An implicit push reads first. A scope closes after its last event.
    fn priority(self) -> u8 {
        match self {
            Self::Header(_) => 4,
            Self::Read(_) | Self::Continue(..) => 3,
            Self::Enter(_) => 2,
            Self::Register(..) | Self::Latch(_) => 1,
            Self::Leave { .. } => 0,
        }
    }
}

struct Schedule {
    // One sequence per frame followed by one per deferred statement.
    base: Vec<usize>,
    events: Vec<SmallVec<[(usize, Event); 2]>>,
    endings: FxHashMap<(usize, usize), usize>,
}

impl Schedule {
    fn new(frames: &[Frame<'_>]) -> Self {
        let mut count = 0;
        let base = frames
            .iter()
            .map(|frame| {
                let start = count;
                count += 1 + frame.deferred.len();
                start
            })
            .collect();
        let mut schedule = Self {
            base,
            events: vec![SmallVec::new(); count],
            endings: FxHashMap::default(),
        };
        for (i, frame) in frames.iter().enumerate() {
            if i != 0 && frame.invocation.1.reachable() {
                schedule.add(frame.invocation, Event::Enter(schedule.base[i]));
            }
            for (id, delayed) in frame.deferred.iter_enumerated() {
                if delayed.registration.reachable() {
                    let sequence = schedule.base[i] + 1 + id.index();
                    schedule.register(
                        frames,
                        (i, delayed.registration),
                        delayed.depth,
                        Cleanup::Run(sequence),
                    );
                }
            }
        }
        schedule
    }

    // A single synthetic dependency per loop closes the cycle. No scans of
    // other reads, loop unrolling or joins on ordinary acyclic bodies.
    fn iterations(&mut self, graph: &mut Graph, pushes: &mut IndexVec<PushId, Push>) {
        for (&(frame, _), destination) in &graph.destinations {
            let &Destination::Loop { first, latch } = destination else {
                continue;
            };
            if !latch.reachable() {
                continue;
            }
            let scope = Scope {
                gate: graph.edges.len(),
                ..latch
            };
            graph.edges.push(SmallVec::new());
            let id = pushes.push(Push::new((frame, scope), Source::Header));
            self.add(
                (frame, Scope {
                    order: first,
                    ..scope
                }),
                Event::Header(id),
            );
            self.add((frame, scope), Event::Latch(id));
        }
    }

    fn sequence(&self, (frame, scope): Point) -> usize {
        self.base[frame] + scope.deferred.map_or(0, |id| id.index() + 1)
    }

    fn add(&mut self, at: Point, event: Event) {
        let sequence = self.sequence(at);
        self.events[sequence].push((at.1.order, event));
    }

    fn register(&mut self, frames: &[Frame<'_>], at: Point, depth: u8, action: Cleanup) {
        let owner = pop_owner(frames, at, depth);
        let sequence = self.sequence(owner);
        let end = owner.1.end;
        let next = self.endings.len();
        let stack = *self.endings.entry((sequence, end)).or_insert_with(|| {
            self.events[sequence].push((end, Event::Leave {
                stack: next,
                first: 0,
            }));
            next
        });
        self.add(at, Event::Register(stack, action));
    }
}

// One entry only for owners that received a deferred action in this
// iteration. A stack containing just restores needs no drain dependency.
#[derive(Default)]
struct Iterations(Vec<FxHashMap<usize, usize>>);

impl Iterations {
    fn register(&mut self, stack: usize, first: usize) {
        if let Some(active) = self.0.last_mut() {
            active.entry(stack).or_insert(first);
        }
    }

    fn finish(
        &mut self,
        header: PushId,
        top: Option<PushId>,
        stacks: &mut [SmallVec<[Cleanup; 2]>],
    ) {
        for (stack, first) in self.0.pop().expect("paired iteration") {
            let actions = &mut stacks[stack];
            if actions.len() > first {
                actions.push(Cleanup::Slice { first, header, top });
                self.register(stack, first);
            }
        }
    }
}

#[derive(Default)]
struct Bindings {
    top: Option<PushId>,
    clock: usize,
    registrations: Vec<PushId>,
    last_read: Vec<usize>,
}

impl Bindings {
    fn record(&mut self, read: &mut Read, top: Option<PushId>) {
        read.previous = top;
        read.clock = self.clock;
        if !self.last_read.is_empty() {
            self.last_read[read.at.1.region] = self.registrations.len();
        }
    }

    fn latch(&mut self, at: Point, header: PushId, top: Option<PushId>) -> Read {
        let mut read = Read::new(at, Use::Latch(header));
        self.record(&mut read, top);
        read
    }

    fn install(&mut self, pushes: &mut IndexVec<PushId, Push>, id: PushId) {
        self.clock += 1;
        pushes[id].installed = self.clock;
        pushes[id].previous = self.top;
        self.top = Some(id);
    }

    fn expire(&mut self, pushes: &mut IndexVec<PushId, Push>, id: PushId) {
        self.clock += 1;
        pushes[id].expires = self.clock;
        while let Some(index) = self.top
            && pushes[index].expires <= self.clock
        {
            self.top = pushes[index].previous;
        }
    }
}

impl Contexts {
    pub(super) fn order(
        &mut self,
        frames: &[Frame<'_>],
        graph: &mut Graph,
        exits: &[Exit],
    ) -> FxHashMap<(usize, usize), PushId> {
        let mut schedule = Schedule::new(frames);
        for (i, read) in self.reads.iter().enumerate() {
            schedule.add(read.at, Event::Read(i));
        }
        for (i, push) in self.pushes.iter_enumerated() {
            let Source::Register { depth } = push.source else {
                unreachable!()
            };
            schedule.register(frames, push.at, depth, Cleanup::Restore(i));
        }
        let mut prefixes = FxHashMap::default();
        if self.repeated {
            schedule.iterations(graph, &mut self.pushes);
            // Without deferred actions, no new push can run on a continue's
            // unwind. Save its actual top instead of rescanning every later
            // producer for each possible prefix of the same loop.
            if frames.iter().all(|frame| frame.deferred.is_empty()) {
                for exit in exits {
                    if let ExitKind::Branch { advance: true, .. } = exit.kind
                        && exit.at.1.reachable()
                    {
                        schedule.add(exit.at, Event::Continue(exit.at.0, exit.at.1.order));
                    }
                }
            }
        }
        let mut stacks = vec![SmallVec::<[Cleanup; 2]>::new(); schedule.endings.len()];
        let mut pending = vec![Event::Enter(0)];
        let mut bindings = Bindings::default();
        if graph.regions.len() > 1 && self.pushes.len() > 1 {
            bindings.registrations.reserve(self.pushes.len());
            bindings.last_read.resize(graph.regions.len(), 0);
        }
        let mut iterations = Iterations::default();
        while let Some(event) = pending.pop() {
            match event {
                Event::Enter(sequence) => {
                    let events = &mut schedule.events[sequence];
                    events.sort_by_key(|&(order, event)| (order, event.priority()));
                    pending.extend(events.iter().map(|&(_, event)| event));
                },
                Event::Header(id) => {
                    iterations.0.push(FxHashMap::default());
                    bindings.install(&mut self.pushes, id);
                },
                Event::Read(index) => bindings.record(&mut self.reads[index], bindings.top),
                Event::Continue(frame, order) => {
                    if let Some(top) = bindings.top {
                        prefixes.insert((frame, order), top);
                    }
                },
                Event::Latch(id) => {
                    self.reads
                        .push(bindings.latch(self.pushes[id].at, id, bindings.top));
                    iterations.finish(id, bindings.top, &mut stacks);
                    bindings.expire(&mut self.pushes, id);
                },
                Event::Register(stack, action) => {
                    if let Cleanup::Restore(i) = action {
                        if !bindings.last_read.is_empty() {
                            bindings.registrations.push(i);
                        }
                        bindings.install(&mut self.pushes, i);
                    } else {
                        iterations.register(stack, stacks[stack].len());
                    }
                    stacks[stack].push(action);
                },
                Event::Leave { stack, first } => {
                    // Pop before running. A cleanup can register another
                    // cleanup on this very scope, or on an outer one.
                    while stacks[stack].len() > first {
                        match stacks[stack].pop().unwrap() {
                            Cleanup::Run(sequence) => {
                                pending.push(event);
                                pending.push(Event::Enter(sequence));
                                break;
                            },
                            Cleanup::Restore(i) => bindings.expire(&mut self.pushes, i),
                            Cleanup::Slice { first, header, top } => {
                                let (frame, mut scope) = self.pushes[header].at;
                                // Before popping even the newest restore, use
                                // this owner's clock to filter the saved top.
                                // Earlier-drained owners have already expired;
                                // older visits on this stack are still live.
                                scope.gate = graph.nodes(1);
                                self.reads.push(bindings.latch((frame, scope), header, top));
                                let source = Source::Drain {
                                    header,
                                    gate: scope.gate,
                                };
                                scope.gate = graph.nodes(1);
                                let id = self.pushes.push(Push::new((frame, scope), source));
                                pending.extend([
                                    event,
                                    Event::Latch(id),
                                    Event::Leave { stack, first },
                                    Event::Header(id),
                                ]);
                                break;
                            },
                        }
                    }
                },
            }
        }
        if !bindings.registrations.is_empty() {
            self.share_fallbacks(graph, &bindings.registrations, &mut bindings.last_read);
        }
        prefixes
    }

    // Outside their own arms, successive conditional pushes are all
    // possible sources. Share the prefix instead of connecting N copies
    // to O(N²) individual predecessors. A later read in either arm, a
    // return or a different enclosing guard can distinguish the sources.
    fn share_fallbacks(&mut self, graph: &mut Graph, order: &[PushId], last: &mut [usize]) {
        // Comparable producers cannot be folded into an opaque union: a
        // later one can shadow an earlier one on exactly the same path.
        let mut count = vec![0usize; last.len()];
        for &id in order {
            count[self.pushes[id].at.1.region] += 1;
        }
        for region in (1..last.len()).rev() {
            let parent = graph.regions[region].parent;
            count[parent] += count[region];
            last[parent] = last[parent].max(last[region]);
        }
        for (before, &id) in order.iter().enumerate() {
            let push = &self.pushes[id];
            let region = push.at.1.region;
            let path = &graph.regions[region];
            if region == 0
                || !matches!(path.guard, Guard::Conditional)
                || last[region] > before
                || count[region] != 1
                || graph.closed.contains_key(&region)
            {
                continue;
            }
            let mut gate = push.at.1.gate;
            let mut older = push.previous;
            if let Some(prev) = older.map(|id| &self.pushes[id])
                && let Some(prefix) = prev.fallbacks
                && graph.regions[prev.at.1.region].parent == path.parent
                // Every member must still be active while the head is.
                && prev.expires >= push.expires
            {
                if gate != prefix.gate {
                    let join = graph.nodes(1);
                    graph.edges[join].extend([gate, prefix.gate]);
                    gate = join;
                }
                older = prefix.older;
            }
            self.pushes[id].fallbacks = Some(Fallbacks { gate, older });
        }
    }
}
