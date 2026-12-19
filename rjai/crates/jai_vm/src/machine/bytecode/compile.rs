//! Translate already-verified slot and place geometry, retaining the original
//! decoded PC for every operation. This path never changes input admission.

use std::collections::BTreeMap;

use jai_jir::OverflowMode;

use super::*;
use crate::machine::decode::{CallTarget, Code, Kind, Op, Recipe, Root, Slot, Step, Width};

impl Code {
    pub(in crate::machine) fn compiled_bytecode(&self) -> Option<&CompiledFunction> {
        self.bytecode
            .get()
            .unwrap_or_else(|| {
                // Concurrent callbacks can race on first use. Protect the wait as
                // well as compilation: a losing futex wait can set errno to EAGAIN.
                jai_ffi::preserving_native_errno(|| self.bytecode.get_or_init(|| compile(self)))
            })
            .as_ref()
    }
}

fn compile(code: &Code) -> Option<CompiledFunction> {
    if !register_extent(code.slot_bytes as usize) {
        return None;
    }
    let mut compiler = Compiler {
        code,
        constants: Vec::new(),
        edges: Vec::new(),
        locations: Vec::new(),
        comparisons: Vec::new(),
        calls: Vec::new(),
        descriptors: Vec::new(),
    };
    let mut hot = 0;
    let mut ops: Box<[ByteOp]> = code
        .ops
        .iter()
        .enumerate()
        .map(|(pc, op)| {
            let op = compiler.emit(pc, op).unwrap_or(ByteOp::Fallback);
            hot += usize::from(!matches!(op, ByteOp::Fallback));
            op
        })
        .collect();
    let trace_groups = compiler.trace_groups(&mut ops);
    hot += trace_groups.len();
    // A branch target inside the run remains independently executable; no
    // instruction is removed. Never fuse across a basic-block boundary.
    for i in (0..ops.len().saturating_sub(1)).rev() {
        // A fused compare commits at its own PC; a failed edge can still
        // resume at the standalone branch using the same edge schedules.
        if let (ByteOp::Compare(compare), ByteOp::Branch { cond, yes, no }) = (ops[i], ops[i + 1])
            && compare.dst == cond
            && code.sources[i].instruction().is_some()
        {
            let index = compiler.comparisons.len() as u32;
            compiler
                .comparisons
                .push(ComparisonBranch { compare, yes, no });
            ops[i] = ByteOp::CompareBranch(index);
        }
        if let ByteOp::StoreFields(next, _, _, count) = ops[i + 1]
            && let ByteOp::StoreFields(place, _, _, run) = &mut ops[i]
            && place.base == next.base
            && code.sources[i].instruction().is_some()
        {
            *run = count.saturating_add(1);
        }
    }
    (hot != 0).then(|| CompiledFunction {
        ops,
        constants: compiler.constants.into_boxed_slice(),
        edges: compiler.edges.into_boxed_slice(),
        locations: compiler.locations.into_boxed_slice(),
        comparisons: compiler.comparisons.into_boxed_slice(),
        calls: compiler.calls.into_boxed_slice(),
        descriptors: compiler.descriptors.into_boxed_slice(),
        trace_groups: trace_groups.into_boxed_slice(),
    })
}

struct Compiler<'a> {
    code: &'a Code,
    constants: Vec<u64>,
    edges: Vec<Edge>,
    locations: Vec<Location>,
    comparisons: Vec<ComparisonBranch>,
    calls: Vec<DirectCall>,
    descriptors: Vec<DescriptorAccess>,
}

impl Compiler<'_> {
    fn trace_groups(&self, ops: &mut [ByteOp]) -> Vec<TraceGroup> {
        let mut compiled = Vec::new();
        let Some(function) = self.code.product.function_for(&self.code.key) else {
            return compiled;
        };
        let groups = function.stack_trace_groups();
        if groups.is_empty() {
            return compiled;
        }
        let mut start = 0;
        while start < ops.len() {
            let Some(source) = self.code.sources[start].instruction() else {
                start += 1;
                continue;
            };
            let i = groups.partition_point(|group| group.end <= source);
            let Some(group) = groups.get(i).filter(|group| group.contains(&source)) else {
                start += 1;
                continue;
            };
            let mut steps = Vec::new();
            for pc in start..ops.len() {
                if self.code.sources[pc]
                    .instruction()
                    .is_none_or(|id| !group.contains(&id))
                {
                    break;
                }
                let Some(step) = self.trace_step(pc) else {
                    break;
                };
                steps.push(step);
            }
            if steps.is_empty() {
                start += 1;
                continue;
            }
            ops[start] = ByteOp::TraceGroup(compiled.len() as u32);
            start += steps.len();
            compiled.push(TraceGroup(steps.into_boxed_slice()));
        }
        compiled
    }

    fn trace_step(&self, pc: usize) -> Option<TraceStep> {
        Some(match self.code.ops[pc] {
            Op::Word { .. }
            | Op::Move { .. }
            | Op::Select { .. }
            | Op::Int { .. }
            | Op::IntCompare { .. }
            | Op::BytesEqual { .. }
            | Op::IntCast { .. } => TraceStep::Register,
            Op::Store {
                recipe,
                src,
                size: len @ (1 | 2 | 4 | 8),
                ..
            } => TraceStep::Store(self.window_place(recipe)?, src, len as u8),
            Op::Load {
                recipe, dst, kind, ..
            } if !self.code.type_results[pc] => {
                TraceStep::Load(self.window_place(recipe)?, dst, kind, Self::layout(kind)?)
            },
            Op::Address { dst, recipe }
                if matches!(self.code.recipes[recipe as usize].root, Root::Frame(_)) =>
            {
                TraceStep::Address(dst, recipe)
            },
            Op::Clear { recipe, size }
                if let Some(place) = self.window_place(recipe)
                    && matches!(place.base, WindowBase::Frame(_)) =>
            {
                TraceStep::Clear(place, size)
            },
            Op::FunctionAddress { function, dst } => TraceStep::Procedure(function, dst),
            Op::Constant { .. } if !self.code.type_results[pc] => TraceStep::Constant,
            _ => return None,
        })
    }
    fn reg(&self, slot: Slot) -> Option<Reg> {
        (slot.is_multiple_of(8) && slot < self.code.slot_bytes).then_some((slot / 8) as Reg)
    }

    fn width(width: Width) -> Option<Scalar> {
        matches!(width.bits, 8 | 16 | 32 | 64).then_some(Scalar {
            bytes: (width.bits / 8) as u8,
            signed: width.signed,
        })
    }

    fn layout(kind: Kind) -> Option<LoadLayout> {
        Some(match kind {
            Kind::Bool => LoadLayout::Bool,
            Kind::Int(width) => LoadLayout::Scalar(Self::width(width)?),
            Kind::F32 | Kind::F64 | Kind::Pointer => LoadLayout::Scalar(Scalar {
                bytes: kind.size() as u8,
                signed: false,
            }),
            Kind::Bytes(_) => return None,
        })
    }

    fn window_place(&self, recipe: u32) -> Option<WindowPlace> {
        let recipe = self.code.recipes.get(recipe as usize)?;
        let (base, mut offset) = match recipe.root {
            Root::Frame(index) => (WindowBase::Frame(index.try_into().ok()?), 0u64),
            Root::Slot(slot) => (WindowBase::Register(self.reg(slot)?), 0),
            _ => return None,
        };
        for step in &recipe.steps {
            match *step {
                Step::DeclaredExtent(_) => {}, // No pointer escapes this access.
                Step::Offset(delta) => offset = offset.checked_add(delta)?,
                Step::Index { .. } => return None,
            }
        }
        Some(WindowPlace {
            base,
            offset: offset.try_into().ok()?,
        })
    }

    fn location(&mut self, recipe: u32) -> Option<u32> {
        let Recipe {
            root: Root::Private(allocation),
            steps,
            ..
        } = self.code.recipes.get(recipe as usize)?
        else {
            return None;
        };
        let mut offset = 0_u64;
        let mut index = None;
        for step in steps {
            match *step {
                Step::DeclaredExtent(_) => {},
                Step::Offset(bytes) => offset = offset.checked_add(bytes)?,
                Step::Index {
                    index: slot,
                    width,
                    stride,
                } if index.is_none() => {
                    index = Some((self.reg(slot)?, Self::width(width)?, stride));
                },
                Step::Index { .. } => return None,
            }
        }
        let id = self.locations.len() as u32;
        self.locations.push(Location {
            allocation: *allocation,
            offset,
            index,
        });
        Some(id)
    }

    fn edge(&mut self, block: u32, moves: u32) -> Option<u32> {
        let target = *self.code.block_starts.get(block as usize)?;
        let mut transfers = BTreeMap::new();
        for &(src, dst, size) in self.code.moves.get(moves as usize)? {
            if size != 8 || transfers.insert(self.reg(dst)?, self.reg(src)?).is_some() {
                return None;
            }
        }
        // Self copies cannot retire metadata. Other inputs are checked before
        // committing any update, so one rich move falls back atomically.
        transfers.retain(|dst, src| dst != src);
        let inputs = transfers.values().copied().collect();
        let schedule = schedule(transfers);
        let index = self.edges.len() as u32;
        self.edges.push(Edge {
            target,
            inputs,
            schedule,
        });
        Some(index)
    }

    fn emit(&mut self, pc: usize, op: &Op) -> Option<ByteOp> {
        Some(match *op {
            Op::CheckIndex {
                index,
                width,
                bound: crate::machine::decode::IndexBound::Fixed(length),
            } => ByteOp::CheckIndex(self.reg(index)?, Self::width(width)?, length),
            Op::NullCheck { value, .. } => ByteOp::CheckNonzero(self.reg(value)?, 8),
            Op::Assert { value } => ByteOp::CheckNonzero(self.reg(value)?, 1),
            Op::CheckIndex {
                index,
                width,
                bound: crate::machine::decode::IndexBound::CountAt(count),
            } => {
                let [
                    Op::LoadDataPointer {
                        dst: pointer,
                        recipe: data,
                    },
                    access,
                ] = self.code.ops.get(pc + 1..pc + 3)?
                else {
                    return None;
                };
                if self.code.sources[pc..pc + 2]
                    .iter()
                    .any(|site| site.instruction().is_none())
                {
                    return None;
                }
                let (recipe, value, kind, op) = match *access {
                    Op::Load {
                        dst, recipe, kind, ..
                    } if !matches!(kind, Kind::Pointer | Kind::Bytes(_))
                        && !self.code.type_results[pc + 2] =>
                    {
                        (
                            recipe,
                            dst,
                            Self::layout(kind)?,
                            ByteOp::DescriptorLoad as fn(u32) -> ByteOp,
                        )
                    },
                    Op::Store {
                        src,
                        recipe,
                        size: size @ (1 | 2 | 4 | 8),
                        ..
                    } => (
                        recipe,
                        src,
                        LoadLayout::Scalar(Scalar {
                            bytes: size as u8,
                            signed: false,
                        }),
                        ByteOp::DescriptorStore as fn(u32) -> ByteOp,
                    ),
                    _ => return None,
                };
                let count = self.window_place(count)?;
                let data = self.window_place(*data)?;
                if count.base != data.base || *pointer == index || *pointer == value {
                    return None;
                }
                let recipe = &self.code.recipes[recipe as usize];
                let Root::Slot(root) = recipe.root else {
                    return None;
                };
                let [
                    Step::Index {
                        index: element,
                        width: element_width,
                        stride,
                    },
                ] = recipe.steps.as_slice()
                else {
                    return None;
                };
                if root != *pointer || *element != index || *element_width != width {
                    return None;
                }
                let descriptor = DescriptorAccess {
                    count,
                    data_offset: data.offset,
                    index: self.reg(index)?,
                    width: Self::width(width)?,
                    pointer: self.reg(*pointer)?,
                    value: self.reg(value)?,
                    stride: *stride,
                    kind,
                };
                let id = self.descriptors.len() as u32;
                self.descriptors.push(descriptor);
                op(id)
            },
            Op::Word { dst, value } => {
                let dst = self.reg(dst)?;
                let index = self.constants.len() as u32;
                self.constants.push(value);
                ByteOp::Const(dst, index)
            },
            Op::Move {
                dst,
                src,
                size: size @ (1 | 2 | 4 | 8),
            } => ByteOp::Move(self.reg(dst)?, self.reg(src)?, size as u8),
            Op::Select {
                dst,
                condition,
                then_value,
                else_value,
                size: size @ (1 | 2 | 4 | 8),
            } => ByteOp::Select {
                bytes: size as u8,
                dst: self.reg(dst)?,
                cond: self.reg(condition)?,
                yes: self.reg(then_value)?,
                no: self.reg(else_value)?,
            },
            Op::Int {
                op,
                width,
                rhs_width,
                overflow,
                dst,
                lhs,
                rhs,
            } if width.bits <= 64
                && rhs_width.bits <= 64
                && (width == rhs_width || op.has_independent_count()) =>
            {
                ByteOp::Alu(Alu {
                    op,
                    dst: self.reg(dst)?,
                    lhs: self.reg(lhs)?,
                    rhs: self.reg(rhs)?,
                    lhs_kind: width.repr(),
                    rhs_kind: rhs_width.repr(),
                    checked: overflow == OverflowMode::Checked,
                })
            },
            Op::Logic { op, dst, lhs, rhs } => {
                ByteOp::Logic(op, self.reg(dst)?, self.reg(lhs)?, self.reg(rhs)?)
            },
            Op::IntCompare {
                op,
                width,
                dst,
                lhs,
                rhs,
            } => {
                let compare = Compare {
                    op,
                    dst: self.reg(dst)?,
                    lhs: self.reg(lhs)?,
                    rhs: self.reg(rhs)?,
                    kind: Self::width(width)?,
                };
                ByteOp::Compare(compare)
            },
            Op::IntCast {
                dst,
                src,
                from,
                to,
                checked,
            } => ByteOp::IntCast {
                dst: self.reg(dst)?,
                src: self.reg(src)?,
                from: Self::width(from)?,
                to: Self::width(to)?,
                checked,
            },
            Op::ReinterpretBool { dst, src } => {
                // An unknown source falls back before the instruction commits.
                ByteOp::IntToBool(self.reg(dst)?, self.reg(src)?, Scalar {
                    bytes: 1,
                    signed: false,
                })
            },
            Op::IntToBool { dst, src, from } => {
                ByteOp::IntToBool(self.reg(dst)?, self.reg(src)?, Self::width(from)?)
            },
            Op::PointerMask { dst, pointer, mask } => ByteOp::PointerMask {
                dst: self.reg(dst)?,
                pointer: self.reg(pointer)?,
                mask: self.reg(mask)?,
            },
            Op::PointerOffset {
                dst,
                pointer,
                index,
                width,
                stride,
                subtract,
            } => ByteOp::PointerOffset {
                dst: self.reg(dst)?,
                base: self.reg(pointer)?,
                index: self.reg(index)?,
                kind: Self::width(width)?,
                stride: u32::try_from(stride).ok()?,
                subtract,
            },
            Op::Load {
                dst,
                recipe,
                kind: Kind::Pointer,
                ..
            } if !self.code.type_results[pc]
                && let Some(place) = self.window_place(recipe) =>
            {
                ByteOp::LoadPointerWindow(place, self.reg(dst)?)
            },
            Op::Load {
                dst, recipe, kind, ..
            } if !matches!(kind, Kind::Pointer | Kind::Bytes(_))
                && let Some(place) = self.window_place(recipe) =>
            {
                ByteOp::LoadWindow(place, self.reg(dst)?, Self::layout(kind)?)
            },
            Op::Store {
                recipe,
                src,
                size: size @ (1 | 2 | 4 | 8),
                ..
            } if let Some(place) = self.window_place(recipe) => {
                ByteOp::StoreFields(place, self.reg(src)?, size as u8, 1)
            },
            Op::Load {
                dst, recipe, kind, ..
            } => ByteOp::LoadLocal(self.reg(dst)?, Self::layout(kind)?, self.location(recipe)?),
            Op::Store {
                src,
                recipe,
                size: size @ (1 | 2 | 4 | 8),
                ..
            } => ByteOp::StoreLocal(self.reg(src)?, size as u8, self.location(recipe)?),
            Op::Clear { recipe, size } => ByteOp::ClearLocal {
                location: self.location(recipe)?,
                len: size,
            },
            Op::Call {
                function: CallTarget::Function(function),
                ref arguments,
                ref results,
                ..
            } if results.len() <= 1
                && results
                    .iter()
                    .all(|(_, kind)| Self::layout(*kind).is_some()) =>
            {
                let arguments = arguments
                    .iter()
                    .map(|&(slot, size)| {
                        matches!(size, 1 | 2 | 4 | 8).then_some((self.reg(slot)?, size as u8))
                    })
                    .collect::<Option<_>>()?;
                let index = u32::try_from(self.calls.len()).ok()?;
                self.calls.push(DirectCall {
                    function,
                    arguments,
                });
                ByteOp::CallDirect(index)
            },
            Op::Return { ref values } => match values.as_slice() {
                [] => ByteOp::Return0,
                &[(slot, size @ (1 | 2 | 4 | 8))] => ByteOp::Return1(self.reg(slot)?, size as u8),
                _ => return None,
            },
            Op::Jump { block, moves } => ByteOp::Jump(self.edge(block, moves)?),
            Op::Branch {
                condition,
                then_block,
                then_moves,
                else_block,
                else_moves,
            } => ByteOp::Branch {
                cond: self.reg(condition)?,
                yes: self.edge(then_block, then_moves)?,
                no: self.edge(else_block, else_moves)?,
            },
            _ => return None,
        })
    }
}

/// Linearize parallel moves. An edge's outgoing use count tracks whether a
/// destination has become writable; a cycle is opened by saving one word.
fn schedule(mut pending: BTreeMap<Reg, Reg>) -> Box<[(Reg, Reg)]> {
    let mut uses = BTreeMap::<Reg, usize>::new();
    for &source in pending.values() {
        *uses.entry(source).or_default() += 1;
    }
    let mut ready: Vec<_> = pending
        .keys()
        .copied()
        .filter(|dst| !uses.contains_key(dst))
        .collect();
    let mut schedule = Vec::with_capacity(pending.len());
    while !pending.is_empty() {
        if let Some(dst) = ready.pop() {
            let src = pending.remove(&dst).expect("ready move remains pending");
            schedule.push((src, dst));
            if src != SCRATCH {
                let count = uses.get_mut(&src).expect("move source has a use count");
                *count -= 1;
                if *count == 0 && pending.contains_key(&src) {
                    ready.push(src);
                }
            }
        } else {
            // With no writable destination, every remaining node lies on a cycle.
            let (&dst, &src) = pending.first_key_value().expect("pending cycle");
            schedule.push((src, SCRATCH));
            pending.insert(dst, SCRATCH);
            ready.push(src);
        }
    }
    schedule.into_boxed_slice()
}
