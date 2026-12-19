//! Bounded partial evaluation of native calls and branches. Run only a certified
//! runtime path: no host execution, VM callbacks, or name-based purity rules.
//! Keep the original instructions on any unknown effect, fault or budget miss.

use jai_base::HashMap;
use jai_jir::{
    BlockId, ByteSource, CertifiedJirFunction, CertifiedJirProgram, DirectCallTarget,
    ExecutableBodyOrigin, ExecutableInstructionSite, ExecutableStage, InstId, Instruction,
};
use jai_semantic_model::{ConstId, ExecutableCallingConvention};
use memory::{Address, Byte, Memory, Value, WORD};

use super::*;

mod constant;
mod instruction;
mod memory;
mod numeric;
mod region;
use region::{Boundary, Region};

pub(super) struct ContextRead {
    pub offset: usize,
    pub bytes: usize,
    pub bits: u128,
}

/// Evaluation scans block storage; emission follows control flow. Match by site.
#[derive(Default)]
pub(super) struct Plan {
    pub calls: HashMap<InstId, Replacement>,
    pub branches: HashMap<BlockId, Bypass>,
}

pub(super) struct Bypass {
    /// None keeps the original jump into the final, effect-free test.
    pub take_then: Option<bool>,
    pub writes: Vec<LocalWrite>,
}

/// Only numeric SSA values and exact, relocation-free value snapshots can
/// outlive a trial. An aggregate is never a host or VM pointer.
pub(super) enum CallResult {
    Scalar(u128),
    Aggregate(Vec<u8>),
}

/// The effect and all results belong to the same proved execution.
/// A checked replacement must rejoin the original call on every result.
pub(super) struct Replacement {
    pub validation: Option<Validation>,
    pub effect: Effect,
    pub results: Vec<CallResult>,
}

pub(super) struct Validation {
    pub context: ValueId,
    pub reads: Vec<ContextRead>,
    pub fallback: jai_base::Inlining,
}

/// A host may re-enter or inspect a published address. Never coalesce
/// stores to caller storage across an output, in either order. The trial
/// records old bytes; an accepted plan carries only exact final runs.
pub(super) enum Effect<W = Vec<LocalWrite>> {
    Pure,
    Writes(W),
    Output(Output),
}

impl<W> Effect<W> {
    pub(super) fn output(&self) -> Option<&Output> {
        match self {
            Self::Output(output) => Some(output),
            Self::Pure | Self::Writes(_) => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct LocalAddress {
    pub place: PlaceId,
    pub offset: u32,
}

/// Do not turn a symbolic address into bytes. Only a pointer into this
/// function's own named storage can be reconstructed by the emitter.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Stored {
    Bytes(Vec<u8>),
    Pointer(LocalAddress),
}

pub(super) struct LocalWrite {
    pub destination: LocalAddress,
    pub value: Stored,
}

pub(super) struct Output {
    pub bytes: Vec<u8>,
    pub error: bool,
}

/// Unproductive scans cannot draw from the extra work reserved for
/// constructing new bytes. Both kinds share one hard byte-transfer limit.
struct Reserve {
    ordinary: Budget,
    progress: usize,
}

struct Budget {
    steps: usize,
    bytes: usize,
}

impl Budget {
    // Work units include frame and edge slots, constant planning, and
    // instructions. Count bytes on every transfer, not only on allocation.
    const MODULE: Self = Self {
        steps: 500_000,
        bytes: 4 << 20,
    };
    const SHARE: Self = Self {
        steps: 64_000,
        bytes: 512 << 10,
    };
    fn take_share(&mut self) -> Self {
        let share = Self {
            steps: self.steps.min(Self::SHARE.steps),
            bytes: self.bytes.min(Self::SHARE.bytes),
        };
        self.steps -= share.steps;
        self.bytes -= share.bytes;
        share
    }
    /// One f32 output in a software math kernel can take thousands of
    /// operations. Repeated writes to the same cursor never earn credit.
    fn refill(&mut self, reserve: &mut Reserve, produced: usize) {
        let requested = (produced * 1024).min(Self::SHARE.steps - self.steps);
        let progress = requested.min(reserve.progress);
        // A second table in the same unit can still use the ordinary pool,
        // but never take its last share from other bodies and guard discovery.
        let ordinary =
            (requested - progress).min(reserve.ordinary.steps.saturating_sub(Self::SHARE.steps));
        let bytes = (produced * 2048)
            .min(Self::SHARE.bytes - self.bytes)
            .min(reserve.ordinary.bytes.saturating_sub(Self::SHARE.bytes));
        self.steps += progress + ordinary;
        self.bytes += bytes;
        reserve.progress -= progress;
        reserve.ordinary.steps -= ordinary;
        reserve.ordinary.bytes -= bytes;
    }
    fn spend(&mut self, n: usize) -> Option<()> {
        self.steps = self.steps.checked_sub(n)?;
        Some(())
    }
    fn charge(&mut self, n: usize) -> Option<()> {
        self.bytes = self.bytes.checked_sub(n)?;
        Some(())
    }
}

/// Candidate bits, not facts about startup. The generated initializer and
/// opaque code can override them before this body is called. Keep only raw
/// known bytes; in particular never give a pointer from one simulation to
/// another. Only the accessed scalar ranges will be tested at the call.
struct Defaults {
    ty: TypeId,
    bytes: Vec<Option<u8>>,
}

impl Defaults {
    fn get(caller: &mut Engine<'_, '_, '_>, ty: TypeId) -> Option<Self> {
        // Module-wide prediction must not cache a miss (or partially unknown
        // fields) caused by the first caller's depleted fuel or constants.
        let program = caller.program;
        let mut engine = Engine::new(caller.e, caller.image, program, caller.reserve);
        let mut keys = program.native_inputs()?.body_order().iter();
        let key = loop {
            engine.fuel.spend(1)?;
            let key = keys.next()?;
            if matches!(
                key.origin,
                ExecutableBodyOrigin::GeneratedInitializer { target, .. } if target == ty
            ) {
                break key;
            }
        };
        let f = program.certified_function(key)?.function();
        engine.fuel.spend(f.instructions.len())?;
        let id = f.instructions.iter().find_map(|inst| {
            let InstructionKind::Constant { constant } = inst.kind else {
                return None;
            };
            let id = inst.results.first()?;
            (f.values[id.0 as usize].ty == ty).then_some(constant)
        })?;
        let value = engine.constant(ty, id)?;
        let bytes = (0..value.len())
            .map(|i| match value.at(i) {
                Byte::Known(n) => Some(n),
                _ => None,
            })
            .collect();
        Some(Self { ty, bytes })
    }

    fn scalar(&self, offset: usize, size: usize) -> Option<u128> {
        let mut raw = [0; 16];
        for (dst, byte) in raw
            .iter_mut()
            .zip(self.bytes.get(offset..offset.checked_add(size)?)?)
        {
            *dst = (*byte)?;
        }
        Some(u128::from_le_bytes(raw))
    }
}

/// Shared limits and one optional lookup for a monolithic optimized unit.
pub(super) struct Evaluator {
    reserve: Reserve,
    defaults: std::cell::OnceCell<Option<Defaults>>,
}

impl Evaluator {
    pub(super) fn new() -> Self {
        Self {
            reserve: Reserve {
                ordinary: Budget::MODULE,
                progress: 1_000_000,
            },
            defaults: Default::default(),
        }
    }

    /// Keep a frame for a straight-line segment, carrying it across a proved
    /// shortcut only if its facts hold on every arrival at the continuation.
    /// A barrier consumes its instruction and forgets all mutable facts.
    pub(super) fn plan(
        &mut self,
        e: &LlvmModuleEmitter<'_>,
        image: Option<&data_image::ImagePlacement<'_>>,
        body: &LlvmEmissionFunction<'_>,
    ) -> Plan {
        let mut plans = Plan::default();
        let LlvmEmissionFunction::Certified(view) = body else {
            return plans;
        };
        if self.reserve.ordinary.steps == 0
            || self.reserve.ordinary.bytes == 0
            || !e.target.little_endian()
            || e.target.pointer_size() != 8
            || e.target.int_size() != 8
            || !eligible(*view)
        {
            return plans;
        }
        let f = view.function();
        let mut engine = Engine::new(e, image, view.program(), &mut self.reserve);
        let mark = engine.memory.mark();
        let mut carry = None;
        let mut next = 0;
        while let Some(block) = f.blocks.get(next) {
            next += 1;
            let region = Region::candidate(f, block);
            let mut segment = if region.is_some() {
                block.instructions.as_slice()
            } else if let Some(last) = block.instructions.iter().rposition(|id| {
                matches!(
                    f.instructions[id.0 as usize].kind,
                    InstructionKind::Call { .. }
                )
            }) {
                &block.instructions[..=last]
            } else {
                &[]
            };
            while !segment.is_empty() || carry.is_some() {
                let Some(mut frame) = carry.take().or_else(|| engine.root_frame(*view)) else {
                    return plans;
                };
                if engine
                    .scan(&mut frame, &mut segment, &mut plans.calls, &self.defaults)
                    .is_some()
                    && let Some(region) = &region
                    && let Some((plan, continuation)) = engine.bypass(&mut frame, region)
                {
                    plans.branches.insert(block.id, plan);
                    if let Some(exit) = continuation {
                        carry = Some(frame);
                        next = exit.0 as usize;
                        break;
                    }
                }
                engine.memory.pop(mark);
            }
        }
        plans
    }
}

enum Prediction<'a> {
    Unconditional,
    ReadInput,
    Guarded(&'a Defaults, Validation),
}

fn eligible(view: CertifiedJirFunction<'_>) -> bool {
    let f = view.function();
    f.flags.runtime
        && !f.flags.policy.is_no_call()
        && f.stack_trace_groups().is_empty()
        && view.key().stage == ExecutableStage::Runtime
}

struct Engine<'e, 'a, 'p> {
    e: &'e LlvmModuleEmitter<'a>,
    image: Option<&'e data_image::ImagePlacement<'a>>,
    program: &'p CertifiedJirProgram,
    reserve: &'e mut Reserve,
    fuel: Budget,
    initial: usize,
    memory: Memory,
    constants: HashMap<(TypeId, ConstId), Value>,
    images: HashMap<u64, Address>,
    prediction: Prediction<'e>,
}

// Both a body and the lazy initializer projection draw from the same
// unit limit. Return unspent work even on an unsupported initializer.
impl Drop for Engine<'_, '_, '_> {
    fn drop(&mut self) {
        let ordinary = self.fuel.steps.min(self.initial);
        self.reserve.ordinary.steps += ordinary;
        self.reserve.progress += self.fuel.steps - ordinary;
        self.reserve.ordinary.bytes += self.fuel.bytes;
    }
}

struct Frame<'p> {
    depth: u8,
    view: CertifiedJirFunction<'p>,
    values: Vec<Option<Value>>,
    places: Vec<Option<Address>>,
    boxes: HashMap<ValueId, Address>,
}

impl<'p> Frame<'p> {
    fn function(&self) -> &'p Function {
        self.view.function()
    }
    fn ty(&self, id: ValueId) -> TypeId {
        self.function().values[id.0 as usize].ty
    }
    fn place_ty(&self, id: PlaceId) -> TypeId {
        self.function().places[id.0 as usize].ty
    }
    fn place(&self, id: PlaceId) -> Option<Address> {
        if let Some(p) = self.places[id.0 as usize] {
            return Some(p);
        }
        let row = &self.function().places[id.0 as usize];
        if row.projections.is_empty()
            && let PlaceRoot::Pointer { value } = row.root
        {
            return self.get(value)?.address();
        }
        None
    }
    fn set_place(&mut self, id: PlaceId, p: Address) {
        self.places[id.0 as usize] = Some(p);
    }
    fn get(&self, id: ValueId) -> Option<&Value> {
        self.values[id.0 as usize].as_ref()
    }
    fn bits(&self, id: ValueId) -> Option<u128> {
        self.get(id)?.bits()
    }
    fn set(&mut self, id: ValueId, value: Value) {
        self.values[id.0 as usize] = Some(value);
    }
    fn args(&self, ids: &[ValueId], fuel: &mut Budget) -> Option<Vec<Value>> {
        fuel.spend(ids.len())?;
        ids.iter().map(|&id| self.get(id).cloned()).collect()
    }
    fn bind(&mut self, block: BlockId, values: Vec<Value>) -> Option<()> {
        let params = &self.function().blocks.get(block.0 as usize)?.parameters;
        if params.len() != values.len() {
            return None;
        }
        for (param, value) in params.iter().zip(values) {
            self.set(param.value, value);
        }
        Some(())
    }
}

impl<'e, 'a, 'p> Engine<'e, 'a, 'p> {
    fn new(
        e: &'e LlvmModuleEmitter<'a>,
        image: Option<&'e data_image::ImagePlacement<'a>>,
        program: &'p CertifiedJirProgram,
        reserve: &'e mut Reserve,
    ) -> Self {
        let fuel = reserve.ordinary.take_share();
        Self {
            e,
            image,
            program,
            initial: fuel.steps,
            fuel,
            reserve,
            memory: Memory::default(),
            constants: HashMap::default(),
            images: HashMap::default(),
            prediction: Prediction::Unconditional,
        }
    }

    fn size(&self, ty: TypeId) -> Option<usize> {
        usize::try_from(self.e.layout_size(ty).ok()?).ok()
    }
    fn frame(&mut self, view: CertifiedJirFunction<'p>, depth: u8) -> Option<Frame<'p>> {
        let f = view.function();
        self.fuel.spend(f.values.len() + f.places.len() + 1)?;
        Some(Frame {
            depth,
            view,
            values: vec![None; f.values.len()],
            places: vec![None; f.places.len()],
            boxes: HashMap::default(),
        })
    }
    fn root_frame(&mut self, view: CertifiedJirFunction<'p>) -> Option<Frame<'p>> {
        let f = view.function();
        let entry = f.blocks.first()?;
        let mut frame = self.frame(view, 0)?;
        let sig = f.signatures.get(&f.signature)?;
        // Resizable formals alias the caller's descriptor. Their prologue
        // is not a private stack copy, even when it looks like one in JIR.
        if self.has_alias_parameter(view)? {
            return None;
        }
        for (i, p) in entry.parameters.iter().enumerate() {
            let value = if i == 0 && sig.context_type.is_some() {
                let Type::Pointer { pointee, .. } = self.e.types.get(p.ty)? else {
                    return None;
                };
                let ty = *pointee;
                let size = self.size(ty)?;
                // LoweredSignature supplies dereferenceable(size) for the
                // hidden Context. Never infer it for an explicit C argument.
                if size == 0 {
                    return None;
                }
                self.fuel.charge(size)?;
                Value::Pointer(self.memory.context(size))
            } else {
                Value::Unknown(self.size(p.ty)?)
            };
            frame.set(p.value, value);
        }
        Some(frame)
    }
    fn scan(
        &mut self,
        frame: &mut Frame<'p>,
        segment: &mut &[InstId],
        plans: &mut HashMap<InstId, Replacement>,
        defaults: &'e std::cell::OnceCell<Option<Defaults>>,
    ) -> Option<()> {
        let view = frame.view;
        let f = view.function();
        while let Some((&id, rest)) = segment.split_first() {
            *segment = rest;
            let inst = &f.instructions[id.0 as usize];
            self.fuel.spend(1)?;
            if !matches!(inst.kind, InstructionKind::Call { .. }) {
                self.instruction(frame, inst)?;
                continue;
            }
            // Only retry a failed call which read pristine Context input.
            // Its temporary allocations and caller writes have been undone.
            let attempt = self.try_call(frame, inst);
            let prediction = std::mem::replace(&mut self.prediction, Prediction::Unconditional);
            let (results, effect, validation) = if let Some((results, effect)) = attempt {
                (results, effect, None)
            } else if matches!(prediction, Prediction::ReadInput) {
                let entry = f.blocks.first()?;
                let sig = f.signatures.get(&f.signature)?;
                let (ty, _) = self.e.types.get(sig.context_type?)?.pointer_parts()?;
                let candidate = defaults.get_or_init(|| Defaults::get(self, ty)).as_ref()?;
                if candidate.ty != ty {
                    return None;
                }
                self.prediction = Prediction::Guarded(candidate, Validation {
                    context: entry.parameters.first()?.value,
                    reads: Vec::new(),
                    fallback: jai_base::Inlining::Automatic,
                });
                let before = self.fuel.steps;
                let attempt = self.try_call(frame, inst);
                let Prediction::Guarded(_, validation) =
                    std::mem::replace(&mut self.prediction, Prediction::Unconditional)
                else {
                    unreachable!("guarded reads only append checks")
                };
                let (results, effect) = attempt?;
                // A simple contextual getter is cheaper than verifying its
                // result. Exclude one-time initializer discovery from cost.
                if validation.reads.is_empty()
                    || (effect.output().is_none() && before - self.fuel.steps < 256)
                {
                    return None;
                }
                (results, effect, Some(validation))
            } else {
                return None;
            };
            // Keep output attributed to its authored call, not the artificial
            // thunk which intentionally has no user source location.
            if effect.output().is_some()
                && matches!(
                    view.key().origin,
                    ExecutableBodyOrigin::GeneratedEntryWrapper { .. }
                )
            {
                return None;
            }
            let barrier = effect.output().is_some() || validation.is_some();
            if !barrier {
                self.fuel.refill(self.reserve, results.len() * WORD);
            }
            plans.insert(id, Replacement {
                validation,
                effect,
                results,
            });
            // The import can re-enter; a fallback can produce different
            // results or arbitrary effects. Neither path forwards facts.
            if barrier {
                return None;
            }
        }
        Some(())
    }

    fn try_call(
        &mut self,
        frame: &mut Frame<'p>,
        inst: &Instruction,
    ) -> Option<(Vec<CallResult>, Effect)> {
        // Preflight the complete tuple before executing an expensive callee.
        // Unsupported results inside the interpreted path stay symbolic.
        let mut results = memory::Templates::default();
        self.fuel.spend(inst.results.len())?;
        for &id in &inst.results {
            let ty = frame.ty(id);
            if self.e.is_aggregate_payload(ty) {
                results.include(self.size(ty)?)?;
            } else if self.e.integer_bits(ty).is_none() && self.e.float_bits(ty).is_none() {
                return None;
            }
        }
        self.memory.begin_call(results);
        let results = self.instruction(frame, inst).and_then(|()| {
            inst.results
                .iter()
                .map(|&id| {
                    let ty = frame.ty(id);
                    if self.e.is_aggregate_payload(ty) {
                        let value = frame.get(id)?;
                        if value.len() != self.size(ty)? {
                            return None;
                        }
                        self.fuel.charge(value.len())?;
                        Some(CallResult::Aggregate(value.known_bytes()?))
                    } else {
                        Some(CallResult::Scalar(frame.bits(id)?))
                    }
                })
                .collect()
        });
        self.memory.finish_trial(results)
    }

    fn has_alias_parameter(&self, view: CertifiedJirFunction<'_>) -> Option<bool> {
        use jai_abi::{IndirectPurpose, ParameterTransport};
        let plan = self.program.abi_plan(view.key())?.canonical();
        Some(plan.parameters().iter().any(|parameter| {
            matches!(
                parameter.transport(),
                ParameterTransport::Indirect(i) if i.purpose() == IndirectPurpose::DescriptorAlias
            )
        }))
    }

    fn store(&mut self, p: Address, value: &Value) -> Option<()> {
        let fresh = self.memory.store(p, value)?;
        if fresh != 0 && matches!(self.prediction, Prediction::Unconditional) {
            self.fuel.refill(self.reserve, fresh);
        }
        Some(())
    }

    fn load(&mut self, p: Address, ty: TypeId, size: usize) -> Option<Value> {
        if size != 0
            && size <= 16
            && (self.e.integer_bits(ty).is_some()
                || self.e.float_bits(ty).is_some()
                || self.e.is_pointer_shaped(ty))
            && let Some(offset) = self.memory.context_input(p, size)
        {
            match &mut self.prediction {
                Prediction::Unconditional | Prediction::ReadInput => {
                    self.prediction = Prediction::ReadInput
                },
                Prediction::Guarded(defaults, validation) => {
                    let guards = &mut validation.reads;
                    if let Some(bits) = defaults.scalar(offset, size)
                        && (!self.e.is_pointer_shaped(ty) || bits == 0)
                    {
                        if !guards.iter().any(|r| r.offset == offset && r.bytes == size) {
                            if guards.len() >= 16 {
                                return None;
                            }
                            guards.push(ContextRead {
                                offset,
                                bytes: size,
                                bits,
                            });
                        }
                        return Some(Value::Scalar(bits, size));
                    }
                },
            }
        }
        self.memory.read(p, size)
    }

    fn call(
        &mut self,
        view: CertifiedJirFunction<'p>,
        args: Vec<Value>,
        depth: u8,
    ) -> Option<Vec<Value>> {
        let name = self
            .program
            .native_inputs()?
            .emission_names()
            .get(view.key())?;
        if !view.is_module_local() || self.e.program_exports.exported(name) {
            return None;
        }
        if depth > 32
            || !eligible(view)
            || self.has_alias_parameter(view)?
            || (jai_base::stack_floor_is_configured()
                && jai_base::stack_exhausted_with_reserve(256 * 1024))
        {
            return None;
        }
        let f = view.function();
        let sig = f.signatures.get(&f.signature)?;
        if sig.calling_convention != ExecutableCallingConvention::Jai || sig.variadic {
            return None;
        }
        let mut frame = self.frame(view, depth)?;
        let mark = self.memory.mark();
        frame.bind(BlockId(0), args)?;
        let values = self.walk(&mut frame, BlockId(0), Boundary::Return);
        self.memory.pop(mark);
        values
    }

    /// Calls and inline control flow share the exact same interpreter. Never
    /// derive a trip count: a loop body can change its own cursor.
    fn walk(
        &mut self,
        frame: &mut Frame<'p>,
        mut pc: BlockId,
        end: Boundary<'_>,
    ) -> Option<Vec<Value>> {
        let f = frame.function();
        loop {
            self.fuel.spend(1)?;
            if let Boundary::Join { exit, excluded, .. } = end {
                if pc == exit {
                    return Some(Vec::new());
                }
                if excluded[pc.0 as usize] {
                    return None;
                }
            }
            let stores = self.memory.trial_stores();
            let block = f.blocks.get(pc.0 as usize)?;
            for id in &block.instructions {
                self.fuel.spend(1)?;
                let inst = &f.instructions[id.0 as usize];
                self.instruction(frame, inst)?;
            }
            let (next, args) = match block.terminator.as_ref()? {
                Terminator::Return { values } => {
                    if !matches!(end, Boundary::Return) {
                        return None;
                    }
                    return frame.args(values, &mut self.fuel);
                },
                Terminator::Branch { target, arguments } => {
                    (*target, frame.args(arguments, &mut self.fuel)?)
                },
                Terminator::ConditionalBranch {
                    condition,
                    then_target,
                    then_arguments,
                    else_target,
                    else_arguments,
                } => {
                    if frame.get(*condition)?.boolean()? {
                        (*then_target, frame.args(then_arguments, &mut self.fuel)?)
                    } else {
                        (*else_target, frame.args(else_arguments, &mut self.fuel)?)
                    }
                },
                Terminator::Switch {
                    value,
                    cases,
                    default,
                    default_arguments,
                } => {
                    self.fuel.spend(cases.len())?;
                    let n = frame.bits(*value)?;
                    let width = self.e.integer_bits(frame.ty(*value))?;
                    let mask = u128::MAX >> (128 - width);
                    if let Some(case) = cases.iter().find(|c| c.value as u128 & mask == n) {
                        (case.target, frame.args(&case.arguments, &mut self.fuel)?)
                    } else {
                        (*default, frame.args(default_arguments, &mut self.fuel)?)
                    }
                },
                Terminator::HostEffect(effect) => {
                    let output = self.e.output_effect(f, effect)?;
                    let function::output::OutputData::String(text) = output.data else {
                        return None;
                    };
                    let string = frame.get(text)?;
                    let ptr = string.field(WORD, WORD)?.address()?;
                    let len = usize::try_from(string.field(0, WORD)?.bits()?).ok()?;
                    self.memory.output(ptr, len, output.error, &mut self.fuel)?;
                    let args = match output.result {
                        Some(id) => vec![Value::Unknown(self.size(frame.ty(id))?)],
                        None => Vec::new(),
                    };
                    (output.resume, args)
                },
                Terminator::Trap { .. } | Terminator::Unreachable | Terminator::Suspend { .. } => {
                    return None;
                },
            };
            // A preheader still enters the test. It must take exactly this
            // exit again, with no repeated writes (including through aliases).
            if let Boundary::Join {
                exit,
                replay: Some(header),
                ..
            } = end
                && next == exit
                && (pc != header || stores != self.memory.trial_stores())
            {
                return None;
            }
            frame.bind(next, args)?;
            pc = next;
        }
    }
}
