//! Context dependencies of a committed expansion. A push can select an
//! otherwise unused actual. Follow conditional fallbacks only as far as
//! the nearest producer guaranteed to run before a particular read.

use super::*;

mod order;

jai_core::define_index!(struct PushId, unordered);

/// The dependency on a run of conditional bindings and where to resume
/// looking for a definite source. A restore still follows the physical links.
#[derive(Clone, Copy)]
struct Fallbacks {
    gate: usize,
    older: Option<PushId>,
}

#[derive(Default)]
pub(super) struct Contexts {
    reads: Vec<Read>,
    pushes: IndexVec<PushId, Push>,
    repeated: bool,
}

#[derive(Clone, Copy)]
struct Read {
    at: Point,
    use_site: Use,
    previous: Option<PushId>,
    // Point in the physical sequence of installs and restores. A later
    // pop must not change this read.
    clock: usize,
    supply: Supply,
}

#[derive(Clone, Copy)]
enum Use {
    Required(FrameNode, &'static str),
    // Index in the frame's controls before removing disabled operations.
    Copy(usize),
    // Only the possible binding on the next visit, never a proof that a
    // Context exists on entry. The header has its own dependency gate.
    Latch(PushId),
    Advance(PushId),
}

#[derive(Clone, Copy)]
enum Source {
    Register { depth: u8 },
    Header,
    // The reverse traversal has its own carry for escaping effects. It can
    // also see the previous forward visit at the original stack depth.
    Drain { header: PushId, gate: usize },
}

struct Push {
    at: Point,
    source: Source,
    previous: Option<PushId>,
    installed: usize,
    expires: usize,
    fallbacks: Option<Fallbacks>,
}

impl Push {
    fn new(at: Point, source: Source) -> Self {
        Self {
            at,
            source,
            previous: None,
            installed: 0,
            expires: usize::MAX,
            fallbacks: None,
        }
    }
}

impl Read {
    fn new(at: Point, use_site: Use) -> Self {
        Self {
            at,
            use_site,
            previous: None,
            clock: 0,
            supply: Supply::Open,
        }
    }
}

impl Contexts {
    pub(super) fn read(&mut self, at: Point, site: FrameNode, operation: &'static str) {
        if at.1.reachable() {
            self.reads
                .push(Read::new(at, Use::Required(site, operation)));
        }
    }

    pub(super) fn push(
        &mut self,
        at: Point,
        depth: u8,
        source: ContextSource,
        control: usize,
        repeated: bool,
    ) {
        if at.1.reachable() {
            if !matches!(source, ContextSource::Explicit(_)) {
                self.reads.push(Read::new(at, Use::Copy(control)));
            }
            self.repeated |= repeated;
            self.pushes.push(Push::new(at, Source::Register { depth }));
        }
    }

    pub(super) fn publish(
        self,
        live: &RawBitSet,
        frames: &mut [Frame<'_>],
        ambient: bool,
    ) -> Result<(), SelectionError> {
        for read in self.reads {
            let (frame, scope) = read.at;
            if matches!(read.use_site, Use::Latch(_) | Use::Advance(_))
                || !live.contains(scope.gate)
            {
                continue;
            }
            if matches!(read.supply, Supply::Bound) {
                if !ambient && let Use::Copy(control) = read.use_site {
                    let CheckedControl::PushContext { source, .. } =
                        &mut frames[frame].controls[control].1
                    else {
                        unreachable!("checked implicit push")
                    };
                    *source = ContextSource::Current;
                }
            } else if ambient {
                *frames[frame].context = true;
            } else if let Use::Required(site, operation) = read.use_site {
                return Err(SelectionError::MissingContext {
                    at: frames[frame].location(site),
                    operation,
                });
            }
        }
        Ok(())
    }

    pub(super) fn close<'a, 'b>(
        &mut self,
        graph: &mut Graph,
        frames: &'a [Frame<'b>],
        exits: &[Exit],
        assertions: Vec<usize>,
    ) -> (RawBitSet, Transfers<'a, 'b>) {
        if self.pushes.is_empty() || self.reads.is_empty() {
            let live = graph.reachable(vec![0]);
            let transfers = Transfers::new(frames, exits, &live, None);
            return (live, transfers);
        }
        graph.branch_continuations(frames, exits);
        let prefixes = self.order(frames, graph, exits);
        // Determine whether each assertion uses its condition from its
        // checked body, not from a dependency on one of its own details.
        let enabled = graph.reachable(assertions);
        // Install structural edges before the first traversal. In particular
        // a chain of N copies from Current closes in one pass, not N scans
        // to discover each immediate predecessor in turn.
        let mut inputs = SmallVec::<[usize; 2]>::new();
        for read in &mut self.reads {
            read.supply =
                graph.context_edges(read, &self.pushes, frames, &enabled, None, |input| {
                    inputs.push(input)
                });
            graph.edges[read.at.1.gate].extend(inputs.drain(..));
        }
        let mut live = RawBitSet::new();
        let mut pending = vec![0];
        loop {
            graph.mark(&mut pending, &mut live);
            let transfers = Transfers::new(frames, exits, &live, Some(graph));
            // A selected operand can itself return past a push. Revisit
            // only live requests with a possible fallback and propagate
            // any newly needed binding through the same structural graph.
            if !transfers.is_empty() {
                let mut follow = |read: &Read| {
                    graph.context_edges(
                        read,
                        &self.pushes,
                        frames,
                        &enabled,
                        Some(&transfers),
                        |node| {
                            if !live.contains(node) {
                                pending.push(node);
                            }
                        },
                    )
                };
                for read in &mut self.reads {
                    if !live.contains(read.at.1.gate) {
                        continue;
                    }
                    if let Use::Latch(header) = read.use_site
                        && matches!(self.pushes[header].source, Source::Header)
                    {
                        for &(frame, mut scope) in transfers.advances(read.at) {
                            // Use the exit's path but the latch's restore
                            // clock. A cleanup may install another binding
                            // during unwind; then start at the full tail.
                            scope.gate = read.at.1.gate;
                            let previous = prefixes
                                .get(&(frame, scope.order))
                                .copied()
                                .or(read.previous);
                            follow(&Read {
                                at: (frame, scope),
                                previous,
                                use_site: Use::Advance(header),
                                ..*read
                            });
                        }
                    }
                    if !matches!(read.supply, Supply::Open) {
                        read.supply = follow(read);
                    }
                }
            }
            if pending.is_empty() {
                return (live, transfers);
            }
        }
    }
}

#[derive(Clone, Copy)]
enum Supply {
    Open,
    // A transfer can expose a shadowed edge even on a read that already
    // needs an ambient fallback on another path.
    Shadowed,
    Bound,
}

enum Cover {
    Full,
    After(PushId),
    Arms(usize),
}

// A read needs only the last surviving installation on each path. A
// region covered by later writes hides its earlier writes, not those in
// sibling arms. A whole choice is covered only when every entry is.
#[derive(Default)]
struct Coverage {
    regions: FxHashMap<usize, Cover>,
    shadowed: bool,
}

impl Coverage {
    fn shadows(
        &mut self,
        graph: &Graph,
        region: usize,
        id: PushId,
        pushes: &IndexVec<PushId, Push>,
        transfers: Option<&Transfers<'_, '_>>,
    ) -> bool {
        let hidden = match self.regions.get(&region) {
            Some(Cover::Full) => true,
            Some(&Cover::After(newer)) => {
                transfers.is_some_and(|t| !t.separates(graph, pushes[id].at, pushes[newer].at))
            },
            _ => false,
        };
        self.shadowed |= hidden;
        hidden
    }

    fn add(
        &mut self,
        graph: &Graph,
        mut region: usize,
        reader: usize,
        transfers: Option<&Transfers<'_, '_>>,
    ) -> bool {
        while !graph.contains(region, reader) {
            self.regions.insert(region, Cover::Full);
            let current = region;
            let path = &graph.regions[region];
            region = path.parent;
            match path.guard {
                Guard::Assertion(_) => continue,
                Guard::Arm { first } => {
                    let choice = &graph.regions[region];
                    let total = match choice.guard {
                        Guard::Pair => 2,
                        Guard::Switch { alternatives, .. } => alternatives,
                        _ => unreachable!("arm parent"),
                    };
                    // Case regions are contiguous. Entry at any preceding
                    // label with uninterrupted #through also reaches this
                    // write. Direct entry here never needs earlier effects.
                    let mut arm = current;
                    while arm > first
                        && !transfers.is_some_and(|t| t.interrupts_arm(arm - 1))
                        && !matches!(self.regions.get(&(arm - 1)), Some(Cover::Full))
                    {
                        arm -= 1;
                        self.regions.insert(arm, Cover::Full);
                    }
                    let Cover::Arms(count) = self.regions.entry(region).or_insert(Cover::Arms(0))
                    else {
                        unreachable!("choice count")
                    };
                    *count += current - arm + 1;
                    if *count < total {
                        return false;
                    }
                    region = choice.parent;
                },
                _ => return false,
            }
        }
        true
    }
}

impl Graph {
    // In a reverse traversal the *reader's registration* must have a
    // continuation. A writer from a final visit ending in break can still
    // supply a read registered in an earlier visit.
    fn reaches_latch(&self, frames: &[Frame<'_>], site: Point, latch: Point) -> bool {
        let mut region = site.1.region;
        loop {
            if self
                .closed
                .get(&self.arm_start(region))
                .is_some_and(|arm| arm.excludes(frames, site, latch))
            {
                return false;
            }
            if region == 0 || region == latch.1.region {
                return true;
            }
            region = self.regions[region].parent;
        }
    }

    // Bound requires coverage of every reachable execution of this read.
    // An implicit copy can fall back to typed defaults; an ordinary read
    // needs the incoming Context on any uncovered path.
    fn context_edges(
        &self,
        read: &Read,
        pushes: &IndexVec<PushId, Push>,
        frames: &[Frame<'_>],
        enabled: &RawBitSet,
        transfers: Option<&Transfers<'_, '_>>,
        mut edge: impl FnMut(usize),
    ) -> Supply {
        let mut coverage = Coverage::default();
        let mut current = read.previous;
        let mut projections = SmallVec::<[(usize, usize); 2]>::new();
        let mut supplied_at = None;
        let reverse = match read.use_site {
            Use::Latch(id) => matches!(pushes[id].source, Source::Drain { .. }),
            _ => false,
        };
        while let Some(index) = current {
            let push = &pushes[index];
            current = push.previous;
            if matches!(read.use_site, Use::Latch(own) | Use::Advance(own) if own == index) {
                break;
            }
            if push.expires <= read.clock {
                continue;
            }
            let producer = push.at.1;
            match push.source {
                Source::Header => {
                    edge(producer.gate);
                    continue;
                },
                Source::Drain { header, gate } => {
                    if self.reaches_latch(frames, read.at, push.at) {
                        edge(producer.gate);
                    }
                    projections.push((pushes[header].installed, gate));
                    continue;
                },
                Source::Register { .. } => {},
            }
            let advance = matches!(read.use_site, Use::Advance(_));
            if advance && transfers::earlier(frames, read.at, push.at) {
                continue;
            }
            let mut region = producer.region;
            let skipped = loop {
                if coverage.shadows(self, region, index, pushes, transfers) {
                    break true;
                }
                let path = &self.regions[region];
                if let Guard::Assertion(node) | Guard::Failure(node) = path.guard
                    && !enabled.contains(node)
                {
                    break true;
                }
                if self.contains(region, read.at.1.region) {
                    break !reverse
                        && matches!(read.use_site, Use::Latch(_))
                        && self
                            .closed
                            .get(&region)
                            .is_some_and(|arm| arm.excludes(frames, push.at, read.at));
                }
                // This chain describes one visit. A previous iteration
                // can contribute even an exclusive arm via its header.
                if self.exclusive(region, read.at.1.region)
                    || !reverse
                        && self
                            .closed
                            .get(&self.arm_start(region))
                            .is_some_and(|arm| arm.excludes(frames, push.at, read.at))
                {
                    break true;
                }
                region = path.parent;
            };
            if skipped {
                continue;
            }
            if !advance && let Some(run) = push.fallbacks {
                edge(run.gate);
                current = run.older;
                continue;
            }
            if producer.gate != read.at.1.gate {
                edge(producer.gate);
            }
            if transfers.is_some_and(|t| {
                t.bypasses(push.at, read.at, Some(self))
                    || t.skips_registration(self, push.at, read.at)
            }) {
                coverage
                    .regions
                    .insert(producer.region, Cover::After(index));
            } else if coverage.add(self, producer.region, read.at.1.region, transfers) {
                supplied_at = Some(push.installed);
                break;
            }
        }
        // Forward carry belongs below every surviving registration in this
        // visit. A newer definite binding shadows it, unlike a delayed push
        // made while draining a subsequent visit.
        for (start, gate) in projections {
            if supplied_at.is_none_or(|install| install < start) {
                edge(gate);
            }
        }
        if supplied_at.is_some() {
            Supply::Bound
        } else if coverage.shadowed {
            Supply::Shadowed
        } else {
            Supply::Open
        }
    }
}
