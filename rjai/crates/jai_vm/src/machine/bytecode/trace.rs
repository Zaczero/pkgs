//! One uninterrupted slice of compiler-issued trace maintenance. The guest
//! record stays in its real allocation. Each operation commits at its original
//! PC; ordinary-window misses return at the first uncharged instruction.
use super::*;
use crate::VmExecutionBudget;
use crate::machine::decode::{Code, Kind, Op, Slot};
use crate::machine::exec::{Frame, SlotWindow, execute_slot_op, resolve, write_procedure_address};
use crate::machine::{Fault, Machine, ReferenceInterpretation};

pub(super) enum TraceStep {
    Register,
    Load(WindowPlace, Slot, Kind, LoadLayout),
    Store(WindowPlace, Slot, u8),
    Clear(WindowPlace, u32),
    Address(Slot, u32),
    Procedure(u32, Slot),
    Constant,
}

pub(in crate::machine) struct TraceGroup(pub(super) Box<[TraceStep]>);

impl CompiledFunction {
    pub(in crate::machine) fn trace_group(&self, id: u32) -> &TraceGroup {
        &self.trace_groups[id as usize]
    }
}

impl TraceGroup {
    #[expect(
        clippy::too_many_arguments,
        reason = "a fused group borrows the same frame and budget as the decoded interpreter"
    )]
    pub(in crate::machine) fn run(
        &self,
        machine: &mut Machine,
        code: &Code,
        stack: &[crate::machine::memory::StorageReference],
        frame: &mut Frame,
        slots: &mut SlotWindow<'_>,
        instructions: &mut u64,
        budget: Option<&VmExecutionBudget>,
        checks: jai_engine::RuntimeCheckMode,
    ) -> Result<bool, Fault> {
        let mut batch = budget.map(crate::InstructionBatch::new);
        let mut tick = |pc: &mut u32| run::charge(pc, instructions, batch.as_mut());
        macro_rules! base {
            ($p:expr) => {{
                match $p.base {
                    WindowBase::Frame(index) => stack[usize::from(index)].clone(),
                    WindowBase::Register(reg) => {
                        let Ok(Some(ReferenceInterpretation::Storage(r))) =
                            slots.interpretation(u32::from(reg) * 8)
                        else {
                            return Ok(false);
                        };
                        r.clone()
                    },
                }
            }};
        }
        let mut steps = self.0.iter();
        while let Some(step) = steps.next() {
            let pc = frame.pc as usize;
            match *step {
                TraceStep::Register => {
                    tick(&mut frame.pc)?;
                    execute_slot_op(&code.ops[pc], slots, checks, |message| {
                        machine.warn(frame, message)
                    })?;
                },
                TraceStep::Procedure(function, dst) => {
                    tick(&mut frame.pc)?;
                    write_procedure_address(machine, frame, slots, dst, function)?;
                },
                TraceStep::Constant => {
                    let Op::Constant {
                        dst,
                        ref address,
                        size,
                    } = code.ops[pc]
                    else {
                        unreachable!("certified constant")
                    };
                    tick(&mut frame.pc)?;
                    let target = slots.destination(dst, size as usize)?;
                    machine
                        .memory
                        .domain()
                        .copy_reference_into(&address.reference, target)?;
                },
                TraceStep::Address(dst, recipe) => {
                    tick(&mut frame.pc)?;
                    resolve(
                        &machine.memory,
                        slots,
                        stack,
                        &[],
                        &[],
                        &code.recipes[recipe as usize],
                    )?
                    .put_pointer(slots, dst)?;
                },
                TraceStep::Clear(place, len) => {
                    let base = base!(place);
                    tick(&mut frame.pc)?;
                    machine.memory.fill_reference(
                        &base.offset_bytes(i128::from(place.offset))?,
                        len as usize,
                        0,
                    )?;
                },
                TraceStep::Load(place, dst, kind, scalar) => {
                    let base = base!(place);
                    if matches!(kind, Kind::Pointer) {
                        let target = slots.destination(dst, 8).expect("certified pointer slot");
                        let result = machine
                            .memory
                            .domain()
                            .with_scalar_window(&base, |w| -> Result<_, Fault> {
                                let Some(cell) = w.cell(place.offset, 8) else {
                                    return Ok(None);
                                };
                                if cell.has_foreign_lanes()? {
                                    return Ok(None);
                                }
                                tick(&mut frame.pc)?;
                                cell.copy_into(target).map(Some)
                            })
                            .transpose()?
                            .flatten();
                        let Some(retired) = result else {
                            return Ok(false);
                        };
                        drop(retired);
                    } else {
                        let committed = machine
                            .memory
                            .domain()
                            .with_scalar_window(&base, |w| -> Result<bool, Fault> {
                                let (mut offset, mut dst, mut scalar) = (place.offset, dst, scalar);
                                loop {
                                    let Some(bits) =
                                        w.cell(offset, scalar.bytes()).and_then(|cell| cell.word())
                                    else {
                                        return Ok(false);
                                    };
                                    tick(&mut frame.pc)?;
                                    let bytes = scalar.extend(bits).to_le_bytes();
                                    if w.retire(slots.replace_bytes(dst, &bytes)?) {
                                        break;
                                    }
                                    let [TraceStep::Load(next, d, k, s), ..] = steps.as_slice()
                                    else {
                                        break;
                                    };
                                    // Replacing a register base would have displaced its storage reference.
                                    if matches!(k, Kind::Pointer) || next.base != place.base {
                                        break;
                                    }
                                    (offset, dst, scalar) = (next.offset, *d, *s);
                                    steps.next();
                                }
                                Ok(true)
                            })
                            .transpose()?
                            .unwrap_or(false);
                        if !committed {
                            return Ok(false);
                        }
                    }
                },
                TraceStep::Store(place, src, len) => {
                    let base = base!(place);
                    let committed = machine
                        .memory
                        .domain()
                        .with_scalar_window(&base, |w| -> Result<bool, Fault> {
                            let (mut offset, mut src, mut len) = (place.offset, src, len);
                            loop {
                                let Some(cell) = w.cell(offset, len) else {
                                    return Ok(false);
                                };
                                let displaced = if let Some(bytes) =
                                    slots.plain_bytes(src, usize::from(len))?
                                {
                                    let mut word = [0; 8];
                                    word[..bytes.len()].copy_from_slice(bytes);
                                    tick(&mut frame.pc)?;
                                    cell.write_word(u64::from_le_bytes(word))?
                                } else {
                                    slots.with_source(src, usize::from(len), |value, source| {
                                        tick(&mut frame.pc)?;
                                        cell.write_rich(value, source)
                                    })?
                                };
                                // Displaced owners must retire outside the lock, before the next PC.
                                if displaced {
                                    break;
                                }
                                // Trace initializers alternate literals and stores. Each literal
                                // still publishes to its own slot at its own charged PC.
                                if let [TraceStep::Register, TraceStep::Store(next, ..), ..] =
                                    steps.as_slice()
                                    && next.base == place.base
                                    && let Op::Word { dst, value } = code.ops[frame.pc as usize]
                                {
                                    tick(&mut frame.pc)?;
                                    steps.next();
                                    if w.retire(slots.replace_bytes(dst, &value.to_le_bytes())?) {
                                        break;
                                    }
                                }
                                let [TraceStep::Store(next, s, n), ..] = steps.as_slice() else {
                                    break;
                                };
                                if next.base != place.base {
                                    break;
                                }
                                (offset, src, len) = (next.offset, *s, *n);
                                steps.next();
                            }
                            Ok(true)
                        })
                        .transpose()?
                        .unwrap_or(false);
                    if !committed {
                        return Ok(false);
                    }
                },
            }
        }
        Ok(true)
    }
}
