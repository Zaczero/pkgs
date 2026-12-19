//! Runtime reachability of Any dispatch. Facts are about one concrete body's
//! incoming argument, never a procedure declaration or a checked expression.
//! Keep dependencies only for unmodified forwarding. Only bodies that actually
//! omitted cases need a replacement draft when another input becomes reachable.

use jai_check::FacetKey;
use jai_jir::{
    Function, FunctionBuilder, InstructionKind as Op, PlaceId, PlaceRoot, Projection, ValueId,
};
use rustc_hash::{FxHashMap, FxHashSet};

// A bit for each Preload tag. Zero is also the union for an empty pack.
const UNKNOWN: u32 = u32::MAX;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Origin {
    Pack,
    Item,
    InfoPointer,
    Info,
    Tag,
}

/// Restrict propagation to signatures with a single eligible argument. A pack
/// can alias its callers' storage; an Any argument itself is always a copy.
struct Input {
    slot: usize,
    origin: Origin,
    tags: u32,
    forwards: FxHashSet<FacetKey>,
    // For shared slices only. Take the set on the first write or escape:
    // later callers then see the effect immediately, even in a cycle.
    pack_callers: Option<FxHashSet<FacetKey>>,
}

#[derive(Default)]
pub(crate) struct Flow {
    inputs: FxHashMap<FacetKey, Input>,
    pending: FxHashMap<FacetKey, FunctionBuilder>,
    retry: Vec<FacetKey>,
    pub(crate) body: Facts,
}

impl Flow {
    pub(crate) fn direct(&mut self, key: FacetKey, slot: usize, origin: Origin) {
        self.inputs.insert(key, Input {
            slot,
            origin,
            tags: 0,
            forwards: FxHashSet::default(),
            pack_callers: (origin == Origin::Pack).then(FxHashSet::default),
        });
    }

    pub(crate) fn call(&mut self, key: FacetKey, args: &[ValueId]) {
        if let Some(input) = self.inputs.get(&key) {
            self.body.calls.push((key, args[input.slot]));
        }
    }

    pub(crate) fn escape(&mut self, key: FacetKey) {
        if self.inputs.contains_key(&key) {
            self.join(key, UNKNOWN);
        }
    }

    fn join(&mut self, key: FacetKey, tags: u32) {
        if tags & !self.inputs[&key].tags == 0 {
            return;
        }
        let mut todo = smallvec::SmallVec::<[_; 4]>::from_elem(key, 1);
        while let Some(key) = todo.pop() {
            let input = self.inputs.get_mut(&key).unwrap();
            if tags & !input.tags != 0 {
                input.tags |= tags;
                todo.extend(input.forwards.iter().copied());
                if self.pending.remove(&key).is_some() {
                    self.retry.push(key);
                }
            }
        }
    }

    // Only writes and escapes propagate back to a caller. The tags supplied
    // by a different caller of a read-only helper cannot alter this pack.
    fn invalidate(&mut self, key: FacetKey) {
        let mut todo = smallvec::SmallVec::<[_; 4]>::from_elem(key, 1);
        while let Some(key) = todo.pop() {
            self.join(key, UNKNOWN);
            if let Some(callers) = self.inputs.get_mut(&key).unwrap().pack_callers.take() {
                todo.extend(callers);
            }
        }
    }

    pub(crate) fn begin(&mut self, key: FacetKey, parameters: &[ValueId]) {
        // Even with unknown tags we must discover effects on a borrowed pack.
        if let Some(input) = self.inputs.get(&key)
            && (input.tags != UNKNOWN || input.pack_callers.is_some())
        {
            self.body.input = Some((parameters[input.slot], input.origin, input.tags));
        }
    }

    pub(crate) fn finish(
        &mut self,
        key: FacetKey,
        builder: FunctionBuilder,
    ) -> Option<FunctionBuilder> {
        if self.body.input.is_none() && self.body.calls.is_empty() {
            self.body.fresh.clear();
            return Some(builder);
        }
        let mut body = std::mem::take(&mut self.body);
        // A pack's storage can be observed by a caller (even a later one).
        // A copied Any only matters to this body and its direct callees.
        if let Some((_, origin, _)) = body.input
            && (origin == Origin::Pack || body.pruned || !body.calls.is_empty())
        {
            let function = builder.draft();
            body.scan(function);
            if body.invalid || origin == Origin::Pack && !body.read_only(function) {
                self.invalidate(key);
            }
        }
        for (callee, value) in body.calls {
            if let Some(&tags) = body.fresh.get(&value) {
                self.join(callee, tags);
            } else if body.values.get(&value) == Some(&self.inputs[&callee].origin) {
                let dest = self.inputs.get_mut(&callee).unwrap();
                if dest.origin == Origin::Pack {
                    if let Some(callers) = &mut dest.pack_callers {
                        callers.insert(key);
                    } else {
                        self.invalidate(key);
                    }
                }
                self.inputs.get_mut(&key).unwrap().forwards.insert(callee);
                self.join(callee, self.inputs[&key].tags);
            } else {
                self.join(callee, UNKNOWN);
            }
        }
        if !body.pruned {
            return Some(builder);
        }
        if body.input.unwrap().2 == self.inputs[&key].tags {
            self.pending.insert(key, builder);
        } else {
            self.retry.push(key);
        }
        None
    }

    pub(crate) fn retry(&mut self) -> Option<FacetKey> {
        self.retry.pop()
    }

    pub(crate) fn seal(self) -> impl Iterator<Item = (FacetKey, FunctionBuilder)> {
        self.pending.into_iter()
    }
}

/// Observe the instructions that actually execute, including inlined defaults,
/// nested expansions and captures. Grow the prefix at dispatch sites and check
/// the remainder before accepting any proof. Later writes matter even for an
/// earlier load (loops); a single invalidation widens the entire input.
#[derive(Default)]
pub(crate) struct Facts {
    input: Option<(ValueId, Origin, u32)>,
    fresh: FxHashMap<ValueId, u32>,
    calls: Vec<(FacetKey, ValueId)>,
    values: FxHashMap<ValueId, Origin>,
    places: FxHashMap<PlaceId, Origin>,
    snapshots: FxHashSet<ValueId>,
    written: FxHashSet<PlaceId>,
    next: usize,
    invalid: bool,
    pub(crate) pruned: bool,
}

impl Facts {
    pub(crate) fn boxed(&mut self, value: ValueId, tag: Option<u32>) {
        if let Some(bit) = tag.and_then(|n| 1u32.checked_shl(n)) {
            self.fresh.insert(value, bit);
        }
    }

    pub(crate) fn pack(&mut self, view: ValueId, elements: &[ValueId]) {
        if let Some(tags) = elements
            .iter()
            .try_fold(0, |bits, v| Some(bits | *self.fresh.get(v)?))
        {
            self.fresh.insert(view, tags);
        }
    }

    pub(crate) fn selector(&mut self, builder: &FunctionBuilder, selector: ValueId) -> Option<u32> {
        let (_, _, tags) = self.input?;
        if tags == UNKNOWN {
            return None;
        }
        self.scan(builder.draft());
        (!self.invalid && self.values.get(&selector) == Some(&Origin::Tag)).then_some(tags)
    }

    fn read_only(&self, function: &Function) -> bool {
        // Every slice load must feed just a tracked direct call or a local
        // snapshot (e.g. `for arg: args`). Both share the backing array.
        let mut loads = self
            .values
            .iter()
            .filter_map(|(&value, &origin)| (origin == Origin::Pack).then_some(value))
            .peekable();
        if loads.peek().is_none() {
            return true;
        }
        let forwarded: FxHashSet<_> = self.calls.iter().map(|&(_, value)| value).collect();
        if !loads
            .clone()
            .all(|v| forwarded.contains(&v) || self.snapshots.contains(&v))
        {
            return false;
        }
        let once = function.single_use_local_values();
        loads.all(|v| once[v.0 as usize])
    }

    fn scan(&mut self, function: &Function) {
        use Origin::*;
        let (param, origin, _) = self.input.unwrap();
        let place = |id: PlaceId| &function.places[id.0 as usize];
        for inst in &function.instructions[self.next..] {
            match inst.kind {
                Op::Store { place: dest, value } => {
                    let root = place(dest).storage_root;
                    if self.places.contains_key(&root) {
                        self.invalid = true;
                    } else if self.written.insert(root)
                        && root == dest
                        && matches!(place(dest).root, PlaceRoot::Stack)
                        && place(dest).initialization == jai_jir::PlaceInitialization::Tracked
                    {
                        if value == param {
                            self.places.insert(dest, origin);
                        } else if let Some(&kind @ (InfoPointer | Item | Pack)) =
                            self.values.get(&value)
                        {
                            if kind == Pack {
                                self.snapshots.insert(value);
                            }
                            self.places.insert(dest, kind);
                        }
                    }
                },
                Op::Load { place } => {
                    if let Some(&kind) = self.places.get(&place) {
                        self.values.insert(inst.results[0], kind);
                    }
                },
                Op::ProjectIndex { result, base, .. } if self.places.get(&base) == Some(&Pack) => {
                    self.places.insert(result, Item);
                },
                Op::ProjectMember { result, base } => {
                    let Some(&kind) = self.places.get(&base) else {
                        continue;
                    };
                    let first = matches!(
                        place(result).projections.last(),
                        Some(Projection::Member { byte_offset: 0, .. })
                    );
                    match (kind, first) {
                        (Pack, false) => self.invalid = true, // .data
                        (Item, true) => {
                            self.places.insert(result, InfoPointer);
                        },
                        (Info, true) => {
                            self.places.insert(result, Tag);
                        },
                        _ => {},
                    }
                },
                Op::ProjectDereference { result, pointer }
                    if self.values.get(&pointer) == Some(&InfoPointer) =>
                {
                    self.places.insert(result, Info);
                },
                Op::AddressOf { place: id, .. }
                | Op::ArrayData { place: id }
                | Op::ArrayViewFromPlace { place: id, .. }
                | Op::ArrayViewFromArray { place: id, .. }
                | Op::AtomicStoreRelease { place: id, .. }
                | Op::AtomicCmpXchg { place: id, .. } => {
                    let root = place(id).storage_root;
                    self.invalid |= self.places.contains_key(&root);
                    self.written.insert(root);
                },
                _ => {},
            }
        }
        self.next = function.instructions.len();
    }
}
