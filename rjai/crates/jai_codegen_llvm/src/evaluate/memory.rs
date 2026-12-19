//! Target storage for speculative execution. A pointer is never a host address.
//! Byte copies keep provenance; observing a partial pointer or unknown lane
//! as an integer, branch condition or output fails the proof.

use std::collections::BTreeMap;
use std::rc::Rc;

use jai_jir::{ExecutableBodyKey, PlaceId};

use super::{Budget, Effect, LocalAddress, LocalWrite, Output, Stored};

// Limit both the constants and the number of transfers added at one site.
const MAX_BYTES: usize = 4096;
const MAX_RUNS: usize = 16;

/// Per-site template limits cover every aggregate result, write and output.
#[derive(Default)]
pub(super) struct Templates {
    runs: usize,
    bytes: usize,
}

impl Templates {
    pub(super) fn include(&mut self, size: usize) -> Option<()> {
        if size == 0 || size > MAX_BYTES - self.bytes || self.runs == MAX_RUNS {
            return None;
        }
        self.runs += 1;
        self.bytes += size;
        Some(())
    }
}

pub(super) const WORD: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Address {
    object: u32,
    offset: u32,
}

impl Address {
    pub(super) fn plus(self, bytes: usize) -> Option<Self> {
        Some(Self {
            offset: self.offset.checked_add(u32::try_from(bytes).ok()?)?,
            ..self
        })
    }
    fn range(self, len: usize) -> Option<std::ops::Range<usize>> {
        let start = self.offset as usize;
        Some(start..start.checked_add(len)?)
    }
}

/// The byte's position within the original pointer is part of its identity.
/// Thus even a partial store *and* a later copy of a different pointer
/// cannot silently reconstitute a valid reference.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Byte {
    Known(u8),
    Pointer(Address, u8),
    // Distinguish untouched caller storage from a store of unknown data.
    Input,
    Unknown,
}

#[derive(Clone, Debug)]
pub(super) enum Value {
    Scalar(u128, usize),
    Pointer(Address),
    Bytes(Rc<[Byte]>),
    Unknown(usize),
}

impl Value {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Scalar(_, size) | Self::Unknown(size) => *size,
            Self::Pointer(_) => WORD,
            Self::Bytes(b) => b.len(),
        }
    }
    pub(super) fn bits(&self) -> Option<u128> {
        match self {
            Self::Scalar(n, _) => Some(*n),
            _ => None,
        }
    }
    pub(super) fn boolean(&self) -> Option<bool> {
        self.bits().map(|n| n != 0)
    }
    pub(super) fn address(&self) -> Option<Address> {
        match self {
            Self::Pointer(p) => Some(*p),
            _ => None,
        }
    }
    pub(super) fn at(&self, i: usize) -> Byte {
        debug_assert!(i < self.len());
        match self {
            Self::Scalar(n, _) => Byte::Known((n >> (8 * i)) as u8),
            Self::Pointer(p) => Byte::Pointer(*p, i as u8),
            Self::Bytes(b) => b[i],
            Self::Unknown(_) => Byte::Unknown,
        }
    }
    pub(super) fn known_bytes(&self) -> Option<Vec<u8>> {
        (0..self.len())
            .map(|i| match self.at(i) {
                Byte::Known(byte) => Some(byte),
                _ => None,
            })
            .collect()
    }
    pub(super) fn read(b: &[Byte]) -> Self {
        if b.len() == WORD
            && let Byte::Pointer(ptr, 0) = b[0]
            && b.iter()
                .enumerate()
                .all(|(i, &byte)| byte == Byte::Pointer(ptr, i as u8))
        {
            return Self::Pointer(ptr);
        }
        if b.len() <= 16 {
            let mut raw = 0u128;
            for (i, &byte) in b.iter().enumerate() {
                let Byte::Known(n) = byte else {
                    return Self::Bytes(b.into());
                };
                raw |= u128::from(n) << (8 * i);
            }
            return Self::Scalar(raw, b.len());
        }
        Self::Bytes(b.into())
    }
    pub(super) fn field(&self, start: usize, len: usize) -> Option<Self> {
        let end = start.checked_add(len)?;
        if end > self.len() {
            return None;
        }
        if len == self.len() {
            return Some(self.clone());
        }
        match self {
            Self::Bytes(b) => Some(Self::read(&b[start..end])),
            Self::Unknown(_) => Some(Self::Unknown(len)),
            _ => Some(Self::read(
                &(start..end).map(|i| self.at(i)).collect::<Vec<_>>(),
            )),
        }
    }
    pub(super) fn write(&self, out: &mut [Byte]) {
        debug_assert_eq!(out.len(), self.len());
        match self {
            Self::Bytes(b) => out.copy_from_slice(b),
            Self::Unknown(_) => out.fill(Byte::Unknown),
            _ => {
                for (i, byte) in out.iter_mut().enumerate() {
                    *byte = self.at(i);
                }
            },
        }
    }
}

enum Origin {
    // Only the frame being emitted has named, replayable slots.
    Stack(Option<PlaceId>),
    Constant,
    Image,
    Context,
    Function(ExecutableBodyKey),
    Expired,
}
struct Allocation {
    origin: Origin,
    bytes: Vec<Byte>,
}

/// Stack lifetimes created after this point expire together.
#[derive(Clone, Copy)]
pub(super) struct Mark(usize);

#[derive(Default)]
pub(super) struct Memory {
    objects: Vec<Allocation>,
    stack: Vec<u32>,
    trial: Option<Trial>,
}

struct SavedByte {
    original: Byte,
    credited: bool,
}

struct Trial {
    stack: Mark,
    first_private: u32,
    results: Templates,
    // Credit new scalar lanes in at most one matching result-sized local
    // of the immediate callee. This is a work estimate, not a proof.
    candidate: Option<(u32, Vec<bool>)>,
    // Count even rewrites of a journalled byte. The last header test must
    // not repeat a store through an alias when it runs on final memory.
    stores: usize,
    // Write in place so every alias sees the latest value. Save the first
    // version of each byte once, including unknowns and pointer fragments.
    effect: Effect<BTreeMap<Address, SavedByte>>,
}

impl Memory {
    fn allocate(&mut self, origin: Origin, bytes: Vec<Byte>) -> Address {
        // Every allocation costs at least one operation in the caller's budget.
        let object = u32::try_from(self.objects.len()).expect("bounded evaluation");
        self.objects.push(Allocation { origin, bytes });
        Address { object, offset: 0 }
    }
    pub(super) fn mark(&self) -> Mark {
        Mark(self.stack.len())
    }
    pub(super) fn pop(&mut self, mark: Mark) {
        for object in self.stack.drain(mark.0..) {
            let allocation = &mut self.objects[object as usize];
            allocation.origin = Origin::Expired;
            allocation.bytes = Vec::new();
        }
    }
    pub(super) fn local(&mut self, place: Option<PlaceId>, size: usize) -> Address {
        let addr = self.allocate(Origin::Stack(place), vec![Byte::Unknown; size]);
        self.stack.push(addr.object);
        addr
    }
    pub(super) fn constant(&mut self, bytes: Vec<Byte>) -> Address {
        self.allocate(Origin::Constant, bytes)
    }
    pub(super) fn image(&mut self, bytes: Vec<Byte>) -> Address {
        self.allocate(Origin::Image, bytes)
    }
    pub(super) fn function(&mut self, key: ExecutableBodyKey) -> Address {
        self.allocate(Origin::Function(key), Vec::new())
    }
    pub(super) fn context(&mut self, size: usize) -> Address {
        let addr = self.allocate(Origin::Context, vec![Byte::Input; size]);
        self.stack.push(addr.object);
        addr
    }
    pub(super) fn target(&self, p: Address) -> Option<&ExecutableBodyKey> {
        match &self.objects[p.object as usize].origin {
            Origin::Function(key) if p.offset == 0 => Some(key),
            _ => None,
        }
    }
    pub(super) fn in_trial(&self) -> bool {
        self.trial.is_some()
    }
    pub(super) fn trial_stores(&self) -> usize {
        self.trial.as_ref().map_or(0, |t| t.stores)
    }
    pub(super) fn begin_trial(&mut self) {
        self.begin_call(Templates::default());
    }
    pub(super) fn begin_call(&mut self, results: Templates) {
        debug_assert!(self.trial.is_none());
        self.trial = Some(Trial {
            stack: self.mark(),
            stores: 0,
            first_private: self.objects.len() as u32,
            results,
            candidate: None,
            effect: Effect::Pure,
        });
    }
    pub(super) fn consider_result(&mut self, p: Address, size: usize) {
        if let Some(t) = &mut self.trial
            && t.results.runs == 1
            && t.results.bytes == size
            && t.candidate.is_none()
        {
            t.candidate = Some((p.object, vec![false; size]));
        }
    }
    /// Reconstruct effects while even slots declared during the trial are
    /// still live. Rejecting any final byte rolls back *all* caller writes.
    pub(super) fn finish_trial<T>(&mut self, result: Option<T>) -> Option<(T, Effect)> {
        let trial = self.trial.take().expect("began evaluation");
        let effect = match trial.effect {
            Effect::Pure => Some(Effect::Pure),
            Effect::Output(output) => Some(Effect::Output(output)),
            Effect::Writes(saved) => {
                let writes = result
                    .as_ref()
                    .and_then(|_| self.writes(&saved, trial.results.runs));
                if writes.is_none() {
                    for (p, SavedByte { original, .. }) in saved {
                        self.objects[p.object as usize].bytes[p.offset as usize] = original;
                    }
                }
                writes.map(|writes| {
                    if writes.is_empty() {
                        Effect::Pure
                    } else {
                        Effect::Writes(writes)
                    }
                })
            },
        };
        // An accepted inline path may have discovered named slots that
        // remain live in the continuation. Calls already pop their frames.
        if result.is_none() || effect.is_none() {
            self.pop(trial.stack);
        }
        result.zip(effect)
    }

    fn local_address(&self, p: Address) -> Option<LocalAddress> {
        let Origin::Stack(Some(place)) = self.objects[p.object as usize].origin else {
            return None;
        };
        Some(LocalAddress {
            place,
            offset: p.offset,
        })
    }

    /// Unknown bytes carry no identity. Two unrelated values can both be
    /// unknown, so only a proved byte equality can eliminate a write.
    fn unchanged(before: Byte, after: Byte) -> bool {
        matches!(before, Byte::Known(_)) && before == after
    }

    fn writes(
        &self,
        saved: &BTreeMap<Address, SavedByte>,
        results: usize,
    ) -> Option<Vec<LocalWrite>> {
        let mut writes = Vec::new();
        let mut journal = saved.iter().map(|(p, old)| (p, old.original)).peekable();
        while let Some((&start, old)) = journal.next() {
            // Preserve contiguous widths, including interior unchanged zeros.
            let slot = &self.objects[start.object as usize].bytes;
            let mut end = start.offset as usize + 1;
            let mut changed = !Self::unchanged(old, slot[end - 1]);
            while let Some((_, old)) =
                journal.next_if(|(p, _)| p.object == start.object && p.offset as usize == end)
            {
                changed |= !Self::unchanged(old, slot[end]);
                end += 1;
            }
            if !changed {
                continue;
            }
            let mut destination = self.local_address(start)?;
            let mut remaining = &slot[start.offset as usize..end];
            while !remaining.is_empty() {
                if writes.len() + results == MAX_RUNS {
                    return None;
                }
                let (value, len) = match remaining[0] {
                    Byte::Known(_) => {
                        let bytes: Vec<_> = remaining
                            .iter()
                            .map_while(|&b| match b {
                                Byte::Known(n) => Some(n),
                                _ => None,
                            })
                            .collect();
                        let len = bytes.len();
                        (Stored::Bytes(bytes), len)
                    },
                    Byte::Pointer(_, 0) => {
                        let target = Value::read(remaining.get(..WORD)?).address()?;
                        (Stored::Pointer(self.local_address(target)?), WORD)
                    },
                    _ => return None,
                };
                writes.push(LocalWrite { destination, value });
                destination.offset += len as u32;
                remaining = &remaining[len..];
            }
        }
        Some(writes)
    }
    fn private(&self, p: Address) -> bool {
        self.trial
            .as_ref()
            .is_some_and(|t| p.object >= t.first_private)
            && matches!(self.objects[p.object as usize].origin, Origin::Stack(None))
    }
    fn after_output(&self) -> bool {
        self.trial
            .as_ref()
            .is_some_and(|t| t.effect.output().is_some())
    }
    pub(super) fn offset(&self, p: Address, by: i64) -> Option<Address> {
        let offset = u32::try_from(i64::from(p.offset).checked_add(by)?).ok()?;
        (offset as usize <= self.objects[p.object as usize].bytes.len())
            .then_some(Address { offset, ..p })
    }
    pub(super) fn compare(&self, a: Address, b: Address) -> Option<bool> {
        if a.object == b.object {
            return Some(a.offset == b.offset);
        }
        if let (Some(a), Some(b)) = (self.target(a), self.target(b))
            && a == b
        {
            return Some(true);
        }
        // Only these allocations are distinct interior ranges of the same
        // validated carrier. Other literals can merge and stack slots can be
        // reused between lifetimes. One-past addresses can coincide too.
        [a, b]
            .into_iter()
            .all(|p| {
                let alloc = &self.objects[p.object as usize];
                matches!(alloc.origin, Origin::Image) && (p.offset as usize) < alloc.bytes.len()
            })
            .then_some(false)
    }
    pub(super) fn read(&self, p: Address, len: usize) -> Option<Value> {
        let alloc = &self.objects[p.object as usize];
        match alloc.origin {
            Origin::Expired | Origin::Function(_) => return None,
            Origin::Context | Origin::Stack(_) if self.after_output() && !self.private(p) => {
                return None;
            },
            _ => {},
        }
        Some(Value::read(alloc.bytes.get(p.range(len)?)?))
    }
    /// A check at the replacement site can only prove reads of untouched
    /// input bytes from within that call, not SSA values read before the site.
    pub(super) fn context_input(&self, p: Address, len: usize) -> Option<usize> {
        let alloc = &self.objects[p.object as usize];
        (self.trial.is_some()
            && !self.after_output()
            && matches!(alloc.origin, Origin::Context)
            && alloc
                .bytes
                .get(p.range(len)?)?
                .iter()
                .all(|&b| b == Byte::Input))
        .then_some(p.offset as usize)
    }
    /// Return fresh destination bytes, excluding repeated and overlapping
    /// writes. Nested scratch never draws from the progress allowance.
    pub(super) fn store(&mut self, p: Address, v: &Value) -> Option<usize> {
        let private = self.private(p);
        let mut fresh = 0;
        let alloc = &mut self.objects[p.object as usize];
        if !matches!(alloc.origin, Origin::Stack(_) | Origin::Context) {
            return None;
        }
        let bytes = alloc.bytes.get_mut(p.range(v.len())?)?;
        if let Some(t) = &mut self.trial
            && !private
            && !bytes.is_empty()
        {
            if !matches!(alloc.origin, Origin::Stack(Some(_))) || bytes.len() > MAX_BYTES {
                return None;
            }
            t.stores += 1;
            if matches!(t.effect, Effect::Pure) {
                t.effect = Effect::Writes(BTreeMap::new());
            }
            let Effect::Writes(saved) = &mut t.effect else {
                return None;
            };
            // A bulk preclear, an unknown write or an address earns no
            // credit, but must not hide a later proved scalar at this lane.
            for (i, &original) in bytes.iter().enumerate() {
                let slot = saved.entry(p.plus(i)?).or_insert(SavedByte {
                    original,
                    credited: false,
                });
                if matches!(v, Value::Scalar(..)) && !slot.credited {
                    slot.credited = true;
                    fresh += 1;
                }
                if saved.len() + t.results.bytes > MAX_BYTES {
                    return None;
                }
            }
        } else if private
            && matches!(v, Value::Scalar(..))
            && let Some((id, seen)) = self.trial.as_mut()?.candidate.as_mut()
            && *id == p.object
        {
            for touched in &mut seen[p.range(v.len())?] {
                fresh += usize::from(!std::mem::replace(touched, true));
            }
        }
        v.write(bytes);
        // A copy of unknown input is not the original value at its destination.
        if matches!(alloc.origin, Origin::Context) {
            for byte in bytes {
                if *byte == Byte::Input {
                    *byte = Byte::Unknown;
                }
            }
        }
        Some(fresh)
    }
    pub(super) fn output(
        &mut self,
        p: Address,
        len: usize,
        error: bool,
        fuel: &mut Budget,
    ) -> Option<()> {
        if !self.private(p) || !(1..=MAX_BYTES).contains(&len) {
            return None;
        }
        let trial = self.trial.as_mut()?;
        if !matches!(trial.effect, Effect::Pure)
            || trial.results.runs == MAX_RUNS
            || len > MAX_BYTES - trial.results.bytes
        {
            return None;
        }
        let out = self.objects[p.object as usize]
            .bytes
            .get_mut(p.range(len)?)?;
        fuel.charge(len)?;
        let bytes = out
            .iter()
            .map(|b| match b {
                Byte::Known(x) => Some(*x),
                _ => None,
            })
            .collect::<Option<_>>()?;
        // A host can mutate its borrowed view or re-enter the guest. The
        // continuation may still inspect unexposed bytes of this frame.
        out.fill(Byte::Unknown);
        trial.effect = Effect::Output(Output { bytes, error });
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn charge_the_complete_result_tuple_and_distinct_result_lanes() {
        let mut results = Templates::default();
        results.include(64).unwrap();
        assert!(results.include(MAX_BYTES - 63).is_none());
        let mut m = Memory::default();
        let caller = m.local(Some(PlaceId(0)), MAX_BYTES);
        m.begin_call(results);
        let result = m.local(None, 64);
        let scratch = m.local(None, 64);
        m.consider_result(result, 64);
        m.consider_result(scratch, 64);
        let word = Value::Scalar(123, 4);
        assert_eq!(m.store(scratch, &word), Some(0));
        assert_eq!(m.store(result, &word), Some(4));
        assert_eq!(m.store(result.plus(1).unwrap(), &word), Some(1));
        assert_eq!(m.store(result, &word), Some(0));
        assert_eq!(m.store(caller, &Value::Unknown(64)), Some(0));
        assert_eq!(m.store(caller, &Value::Pointer(scratch)), Some(0));
        assert_eq!(m.store(caller, &word), Some(4));
        assert_eq!(m.store(caller, &Value::Unknown(4)), Some(0));
        assert_eq!(m.store(caller, &word), Some(0));
        assert!(m.store(caller, &Value::Unknown(MAX_BYTES - 63)).is_none());
        assert!(m.finish_trial(None::<()>).is_none());

        let mut results = Templates::default();
        for _ in 0..MAX_RUNS {
            results.include(1).unwrap();
        }
        assert!(results.include(1).is_none());
        m.begin_call(results);
        m.store(caller, &word).unwrap();
        assert!(m.finish_trial(Some(())).is_none());
        assert_eq!(m.read(caller, 4).unwrap().at(0), Byte::Unknown);
    }

    #[test]
    fn retry_restores_partial_pointer_and_overlapping_writes() {
        let mut m = Memory::default();
        let a = m.local(Some(PlaceId(0)), WORD);
        let b = m.local(Some(PlaceId(1)), WORD);
        m.store(a, &Value::Pointer(b)).unwrap();
        let byte = a.plus(3).unwrap();
        m.begin_trial();
        m.store(byte, &Value::Scalar(7, 1)).unwrap();
        m.store(byte, &Value::Scalar(8, 1)).unwrap();
        assert_eq!(m.read(byte, 1).unwrap().bits(), Some(8));
        // A caller slot cannot retain the address of expiring scratch.
        let tmp = m.local(None, 1);
        m.store(b, &Value::Pointer(tmp)).unwrap();
        assert!(m.finish_trial(Some(())).is_none());
        assert_eq!(m.read(a, WORD).unwrap().address(), Some(b));
        assert_eq!(m.read(b, WORD).unwrap().at(0), Byte::Unknown);
        assert!(m.read(tmp, 1).is_none());

        m.begin_trial();
        m.store(byte, &Value::Scalar(1, 1)).unwrap();
        m.store(byte, &Value::Scalar(2, 2)).unwrap();
        m.store(a, &Value::Scalar(3, 1)).unwrap();
        let Some(((), Effect::Writes(runs))) = m.finish_trial(Some(())) else {
            panic!("known byte ranges")
        };
        assert_eq!(runs.len(), 2);
        assert_eq!(runs[0].destination, LocalAddress {
            place: PlaceId(0),
            offset: 0
        });
        assert_eq!(runs[0].value, Stored::Bytes(vec![3]));
        assert_eq!(runs[1].destination.offset, 3);
        assert_eq!(runs[1].value, Stored::Bytes(vec![2, 0]));
        assert_eq!(m.read(a, WORD).unwrap().at(1), Byte::Pointer(b, 1));
    }

    #[test]
    fn replay_needs_a_whole_pointer_to_named_storage() {
        let mut m = Memory::default();
        let array = m.local(Some(PlaceId(0)), 128);
        let item = array.plus(96).unwrap();
        m.begin_trial();
        let binding = m.local(Some(PlaceId(1)), WORD);
        m.store(binding, &Value::Pointer(item)).unwrap();
        let Some(((), Effect::Writes(writes))) = m.finish_trial(Some(())) else {
            panic!("a loop binding can retain the address of a local element")
        };
        assert_eq!(writes.len(), 1);
        assert_eq!(writes[0].destination.place, PlaceId(1));
        assert_eq!(
            writes[0].value,
            Stored::Pointer(LocalAddress {
                place: PlaceId(0),
                offset: 96
            })
        );

        let binding = m.local(Some(PlaceId(2)), WORD);
        m.begin_trial();
        m.store(binding, &Value::Pointer(item)).unwrap();
        m.store(binding.plus(4).unwrap(), &Value::Scalar(0, 1))
            .unwrap();
        assert!(m.finish_trial(Some(())).is_none());
        assert_eq!(m.read(binding, WORD).unwrap().at(0), Byte::Unknown);
    }

    #[test]
    fn effect_limits_discard_partial_work_without_charging_an_oversized_borrow() {
        let mut m = Memory::default();
        let caller = m.local(Some(PlaceId(0)), MAX_BYTES + 1);
        let mut fuel = Budget::MODULE;
        let available = fuel.bytes;
        m.begin_trial();
        let temp = m.local(None, MAX_BYTES + 1);
        assert!(m.output(temp, MAX_BYTES + 1, false, &mut fuel).is_none());
        assert_eq!(fuel.bytes, available);
        assert!(m.finish_trial(None::<()>).is_none());

        let byte = Value::Scalar(1, 1);
        m.begin_trial();
        for i in 0..=MAX_RUNS {
            m.store(caller.plus(i * 2).unwrap(), &byte).unwrap();
        }
        assert!(m.finish_trial(Some(())).is_none());
        assert_eq!(m.read(caller, 1).unwrap().at(0), Byte::Unknown);
        m.begin_trial();
        m.store(caller, &byte).unwrap();
        assert!(
            m.store(caller.plus(1).unwrap(), &Value::Unknown(MAX_BYTES))
                .is_none()
        );
        assert!(m.finish_trial(None::<()>).is_none());
        assert_eq!(m.read(caller, 1).unwrap().at(0), Byte::Unknown);
    }

    #[test]
    fn a_reentrant_borrow_and_caller_writes_cannot_share_a_replacement() {
        let mut m = Memory::default();
        let caller = m.local(Some(PlaceId(0)), 1);
        let mut fuel = Budget::MODULE;
        let byte = Value::Scalar(7, 1);
        m.store(caller, &byte).unwrap();
        m.begin_trial();
        assert!(m.output(caller, 1, false, &mut fuel).is_none());
        m.store(caller, &Value::Scalar(3, 1)).unwrap();
        let tmp = m.local(None, 1);
        m.store(tmp, &byte).unwrap();
        assert!(m.output(tmp, 1, false, &mut fuel).is_none());
        assert!(m.finish_trial(None::<()>).is_none());
        assert_eq!(m.read(caller, 1).unwrap().bits(), Some(7));

        m.begin_trial();
        let tmp = m.local(None, 1);
        m.store(tmp, &byte).unwrap();
        m.output(tmp, 1, false, &mut fuel).unwrap();
        assert!(m.read(caller, 1).is_none());
        assert!(m.store(caller, &byte).is_none());
        assert!(m.finish_trial(None::<()>).is_none());
    }
}
