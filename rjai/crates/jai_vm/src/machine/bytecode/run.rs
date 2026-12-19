//! One uninterrupted scalar segment over the activation’s authoritative slots.

use jai_engine::RuntimeCheckMode;

use super::*;
use crate::VmExecutionBudget;
use crate::machine::Fault;
use crate::machine::exec::arithmetic::offset_address;
use crate::machine::exec::{FlatFrame, SlotWindow};

pub(in crate::machine) enum TransferWord {
    Plain(u64),
    Pointer(jai_memory::ReferenceWord<crate::machine::ReferenceInterpretation>),
}

pub(in crate::machine) enum Transfer {
    TraceGroup(u32),
    Fallback,
    Call { index: u32, pointers: bool },
    Return(Option<(TransferWord, u8)>),
}

pub(in crate::machine) fn extend(kind: crate::machine::decode::Kind, value: u64) -> u64 {
    if kind == crate::machine::decode::Kind::Bool {
        // Unlike a memory load, register transfers have unspecified upper bits.
        return u64::from(value as u8 != 0);
    }
    Scalar {
        bytes: kind.size() as u8,
        signed: matches!(kind, crate::machine::decode::Kind::Int(width) if width.signed),
    }
    .extend(value)
}

impl SlotWindow<'_> {
    fn write_lanes(&mut self, reg: Reg, len: u8, value: u64) -> Result<(), Fault> {
        if len == 8 {
            self.write_word(reg, value);
            Ok(())
        } else {
            self.write(u32::from(reg) * 8, &value.to_le_bytes()[..usize::from(len)])
        }
    }

    fn transferable(&self, reg: Reg) -> bool {
        self.read_word(reg, 8).is_some() || self.storage_word(reg).is_some()
    }

    fn transfer_word(&self, reg: Reg, len: u8) -> Option<TransferWord> {
        if let Some(bits) = self.read_word(reg, len) {
            Some(TransferWord::Plain(bits))
        } else if len == 8 {
            self.pointer_word(reg).map(TransferWord::Pointer)
        } else {
            None
        }
    }

    fn ready(&self, edge: &Edge) -> bool {
        // Grouped retirement of rich destinations stays in the decoded move.
        edge.inputs.iter().all(|&reg| self.transferable(reg))
            && (self.compact
                || edge
                    .schedule
                    .iter()
                    .all(|&(_, dst)| dst == SCRATCH || self.move_target(dst)))
    }

    fn apply(&mut self, edge: &Edge) {
        let mut scratch = None;
        for &(src, dst) in &edge.schedule {
            let value = if src == SCRATCH {
                scratch.take().expect("scheduled cycle")
            } else {
                self.transfer_word(src, 8)
                    .expect("validated parallel input")
            };
            if dst == SCRATCH {
                scratch = Some(value);
            } else {
                match value {
                    TransferWord::Plain(bits) => self.write_word(dst, bits),
                    TransferWord::Pointer(pointer) => drop(
                        self.destination(u32::from(dst) * 8, 8)
                            .expect("register")
                            .replace_reference_word(pointer)
                            .expect("whole register"),
                    ),
                }
            }
        }
    }
}

impl CompiledFunction {
    pub(in crate::machine) fn starts_at(&self, pc: u32) -> bool {
        !matches!(self.ops[pc as usize], ByteOp::Fallback)
    }

    pub(in crate::machine) fn call(&self, index: u32) -> &DirectCall {
        &self.calls[index as usize]
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "disjoint frame borrows, PC and shared budget stay explicit"
    )]
    pub(in crate::machine) fn run(
        &self,
        slots: &mut SlotWindow<'_>,
        memory: &crate::machine::memory::MemoryDomain,
        stack: &[crate::machine::memory::StorageReference],
        mut places: Option<FlatFrame<'_>>,
        pc: &mut u32,
        instructions: &mut u64,
        budget: Option<&VmExecutionBudget>,
        checks: RuntimeCheckMode,
    ) -> Result<Transfer, Fault> {
        let mut batch = budget.map(crate::InstructionBatch::new);
        loop {
            // Resolve read-only fast-path preconditions before charging. A miss
            // changes no guest state: the decoded operation gets the charge and
            // raises any diagnostic in its ordinary order.
            macro_rules! need {
                ($value:expr) => {
                    match $value {
                        Some(value) => value,
                        None => return Ok(Transfer::Fallback),
                    }
                };
            }
            macro_rules! read {
                ($reg:expr, $bytes:expr) => {
                    need!(slots.read_word($reg, $bytes))
                };
            }
            macro_rules! word {
                ($reg:expr, $value:expr) => {{
                    let value = $value;
                    charge(pc, instructions, batch.as_mut())?;
                    slots.write_word($reg, value);
                }};
            }
            macro_rules! edge {
                ($edge:expr) => {{
                    let edge = &self.edges[$edge as usize];
                    if !slots.ready(edge) {
                        return Ok(Transfer::Fallback);
                    }
                    charge(pc, instructions, batch.as_mut())?;
                    if let Some(batch) = batch.as_mut() {
                        batch.branches += 1;
                    }
                    slots.apply(edge);
                    *pc = edge.target;
                }};
            }
            macro_rules! local_range {
                ($location:expr, $bytes:expr, $places:expr) => {{
                    let location = self.locations[$location as usize];
                    let mut offset = i128::from(location.offset);
                    if let Some((index, kind, stride)) = location.index {
                        let index = kind.as_i128(read!(index, kind.bytes));
                        offset = need!(
                            index
                                .checked_mul(i128::from(stride))
                                .and_then(|delta| offset.checked_add(delta))
                        );
                    }
                    need!(
                        location
                            .allocation
                            .range(offset, $bytes as usize, $places.len())
                            .ok()
                    )
                }};
            }
            macro_rules! window_base {
                ($place:expr) => {{
                    match $place.base {
                        WindowBase::Frame(index) => &stack[usize::from(index)],
                        WindowBase::Register(reg) => {
                            if slots.compact {
                                return Ok(Transfer::Fallback);
                            }
                            let Some(crate::machine::ReferenceInterpretation::Storage(reference)) =
                                slots.interpretation(u32::from(reg) * 8).ok().flatten()
                            else {
                                return Ok(Transfer::Fallback);
                            };
                            reference
                        },
                    }
                }};
            }
            match self.ops[*pc as usize] {
                ByteOp::TraceGroup(end) => return Ok(Transfer::TraceGroup(end)),
                ByteOp::CheckIndex(reg, width, length) => {
                    let index = width.as_i128(read!(reg, width.bytes));
                    if index < 0 || index >= i128::from(length) {
                        return Ok(Transfer::Fallback);
                    }
                    charge(pc, instructions, batch.as_mut())?;
                },
                ByteOp::CheckNonzero(reg, bytes) => {
                    // A pointer need not be a plain word. Observe its initialized
                    // bytes without transferring or dropping the reference.
                    let value = need!(slots.bytes(u32::from(reg) * 8, usize::from(bytes)).ok());
                    if value.iter().all(|&b| b == 0) {
                        return Ok(Transfer::Fallback);
                    }
                    charge(pc, instructions, batch.as_mut())?;
                },
                op @ (ByteOp::DescriptorLoad(id) | ByteOp::DescriptorStore(id)) => {
                    if slots.compact {
                        return Ok(Transfer::Fallback);
                    }
                    let d = self.descriptors[id as usize];
                    let index = d.width.as_i128(read!(d.index, d.width.bytes));
                    let store = if matches!(op, ByteOp::DescriptorStore(_)) {
                        Some(read!(d.value, d.kind.bytes()))
                    } else {
                        None
                    };
                    let base = window_base!(d.count).clone();
                    let target = slots.destination(u32::from(d.pointer) * 8, 8)?;
                    let result = memory
                        .with_scalar_window(&base, |w| -> Result<_, Fault> {
                            let Some(count) =
                                w.cell(d.count.offset, 8).and_then(|cell| cell.word())
                            else {
                                return Ok(None);
                            };
                            if index < 0 || index >= i128::from(count as i64) {
                                return Ok(None);
                            }
                            charge(pc, instructions, batch.as_mut())?;
                            let Some(data) = w.cell(d.data_offset, 8) else {
                                return Ok(None);
                            };
                            let Some(pointer) = data.storage_pointer() else {
                                return Ok(None);
                            };
                            charge(pc, instructions, batch.as_mut())?;
                            // Commit the captured pointer at its own PC, even on a later
                            // miss. Never run another PC across a displaced owner.
                            let retired = data.copy_into(target)?;
                            if w.retire(retired) {
                                return Ok(None);
                            }
                            let Some(offset) = (index as u64)
                                .checked_mul(d.stride)
                                .and_then(|n| u32::try_from(n).ok())
                            else {
                                return Ok(None);
                            };
                            let Some(mut elements) = w.follow(&pointer) else {
                                return Ok(None);
                            };
                            let Some(cell) = elements.cell(offset, d.kind.bytes()) else {
                                return Ok(None);
                            };
                            if let Some(bits) = store {
                                charge(pc, instructions, batch.as_mut())?;
                                cell.write_word(bits)?;
                                Ok(Some(None))
                            } else {
                                let Some(bits) = cell.word() else {
                                    return Ok(None);
                                };
                                charge(pc, instructions, batch.as_mut())?;
                                Ok(Some(Some(bits)))
                            }
                        })
                        .transpose()?
                        .flatten();
                    if let Some(bits) = need!(result) {
                        slots.write_word(d.value, d.kind.extend(bits));
                    }
                },
                ByteOp::Fallback => return Ok(Transfer::Fallback),
                ByteOp::CallDirect(index) => {
                    let mut pointers = false;
                    for &(reg, bytes) in &self.calls[index as usize].arguments {
                        if slots.read_word(reg, bytes).is_none() {
                            if bytes != 8 || slots.storage_word(reg).is_none() {
                                return Ok(Transfer::Fallback);
                            }
                            pointers = true;
                        }
                    }
                    return Ok(Transfer::Call { index, pointers });
                },
                ByteOp::Return0 => return Ok(Transfer::Return(None)),
                ByteOp::Return1(reg, bytes) => {
                    return Ok(Transfer::Return(Some((
                        need!(slots.transfer_word(reg, bytes)),
                        bytes,
                    ))));
                },
                ByteOp::Const(dst, index) => word!(dst, self.constants[index as usize]),
                ByteOp::Move(dst, src, bytes) => {
                    let value = read!(src, bytes);
                    charge(pc, instructions, batch.as_mut())?;
                    slots.write_lanes(dst, bytes, value)?;
                },
                ByteOp::Select {
                    dst,
                    cond,
                    yes,
                    no,
                    bytes,
                } => {
                    let selected = if read!(cond, 1) as u8 != 0 { yes } else { no };
                    let value = read!(selected, bytes);
                    charge(pc, instructions, batch.as_mut())?;
                    slots.write_lanes(dst, bytes, value)?;
                },
                ByteOp::Alu(alu) => {
                    let lhs = read!(alu.lhs, alu.lhs_kind.bytes() as u8);
                    let rhs = read!(alu.rhs, alu.rhs_kind.bytes() as u8);
                    word!(alu.dst, need!(alu.eval(lhs, rhs, checks)));
                },
                ByteOp::Logic(op, dst, lhs, rhs) => {
                    let a = read!(lhs, 1) as u8 != 0;
                    let b = read!(rhs, 1) as u8 != 0;
                    let value = match op {
                        BinaryOp::And => a & b,
                        BinaryOp::Or => a | b,
                        BinaryOp::Xor => a ^ b,
                        _ => return Ok(Transfer::Fallback),
                    };
                    word!(dst, u64::from(value));
                },
                ByteOp::Compare(compare) => {
                    word!(
                        compare.dst,
                        compare.eval(
                            read!(compare.lhs, compare.kind.bytes),
                            read!(compare.rhs, compare.kind.bytes)
                        )
                    );
                },
                ByteOp::CompareBranch(index) => {
                    let ComparisonBranch { compare, yes, no } = self.comparisons[index as usize];
                    let truth = compare.eval(
                        read!(compare.lhs, compare.kind.bytes),
                        read!(compare.rhs, compare.kind.bytes),
                    );
                    word!(compare.dst, truth);
                    edge!(if truth != 0 { yes } else { no });
                },
                ByteOp::IntCast {
                    dst,
                    src,
                    from,
                    to,
                    checked,
                } => {
                    let value = from.extend(read!(src, from.bytes));
                    if checked && !fits_cast(from, to, value) {
                        return Ok(Transfer::Fallback);
                    }
                    if from.bytes == to.bytes {
                        charge(pc, instructions, batch.as_mut())?;
                        slots.write_lanes(dst, to.bytes, value)?;
                    } else {
                        word!(dst, to.extend(value));
                    }
                },
                ByteOp::IntToBool(dst, src, kind) => {
                    word!(dst, u64::from(kind.extend(read!(src, kind.bytes)) != 0))
                },
                ByteOp::PointerMask { dst, pointer, mask } => {
                    let mask = read!(mask, 8);
                    if let Some(storage) = slots.storage_word(pointer) {
                        charge(pc, instructions, batch.as_mut())?;
                        slots.write_reference(u32::from(dst) * 8, storage.masked(mask)?)?;
                    } else {
                        word!(dst, read!(pointer, 8) & mask);
                    }
                },
                ByteOp::PointerOffset {
                    dst,
                    base,
                    index,
                    kind,
                    subtract,
                    stride,
                } => {
                    let index = read!(index, kind.bytes);
                    if let Some(storage) = slots.storage_word(base) {
                        let width = crate::machine::decode::Width {
                            bits: u16::from(kind.bytes) * 8,
                            signed: kind.signed,
                        };
                        charge(pc, instructions, batch.as_mut())?;
                        let delta = crate::machine::exec::arithmetic::displacement(
                            kind.as_i128(index),
                            width,
                            u64::from(stride),
                            subtract,
                        )?;
                        slots.write_reference(u32::from(dst) * 8, storage.offset_bytes(delta)?)?;
                        continue;
                    }
                    let address = read!(base, 8);
                    let index = kind.extend(index);
                    word!(
                        dst,
                        offset_address(address, index, u64::from(stride), subtract)
                    );
                },
                ByteOp::LoadPointerWindow(place, dst) => {
                    if slots.compact {
                        return Ok(Transfer::Fallback);
                    }
                    let base = window_base!(place).clone();
                    let target = slots.destination(u32::from(dst) * 8, 8)?;
                    let result = memory
                        .with_scalar_window(&base, |w| -> Result<_, Fault> {
                            let Some(cell) = w.cell(place.offset, 8) else {
                                return Ok(None);
                            };
                            if cell.has_foreign_lanes()? {
                                return Ok(None);
                            }
                            charge(pc, instructions, batch.as_mut())?;
                            cell.copy_into(target).map(Some)
                        })
                        .transpose()?
                        .flatten();
                    // A replaced slot can retire owners. Drop them outside the lock.
                    drop(need!(result));
                },
                ByteOp::LoadWindow(place, dst, kind) => {
                    let base = window_base!(place);
                    let value = need!(
                        memory
                            .with_scalar_window(base, |w| w
                                .cell(place.offset, kind.bytes())?
                                .word())
                            .flatten()
                    );
                    word!(dst, kind.extend(value));
                },
                ByteOp::StoreFields(place, _, _, count) => {
                    let base = window_base!(place);
                    let start = *pc as usize;
                    let finished = memory
                        .with_scalar_window(base, |w| -> Result<bool, Fault> {
                            for op in &self.ops[start..start + usize::from(count)] {
                                let ByteOp::StoreFields(p, src, len, _) = *op else {
                                    unreachable!("adjacent store run")
                                };
                                let Some(cell) = w.cell(p.offset, len) else {
                                    return Ok(false);
                                };
                                let displaced = if let Some(bits) = slots.read_word(src, len) {
                                    charge(pc, instructions, batch.as_mut())?;
                                    cell.write_word(bits)?
                                } else if !slots.compact {
                                    slots.with_source(
                                        u32::from(src) * 8,
                                        usize::from(len),
                                        |value, source| {
                                            charge(pc, instructions, batch.as_mut())?;
                                            cell.write_rich(value, source)
                                        },
                                    )?
                                } else {
                                    return Ok(false);
                                };
                                // Release displaced owners outside the lock, before the next original PC.
                                if displaced {
                                    break;
                                }
                            }
                            Ok(true)
                        })
                        .transpose()?
                        .unwrap_or(false);
                    if !finished {
                        return Ok(Transfer::Fallback);
                    }
                },
                ByteOp::LoadLocal(dst, kind, location) => {
                    let places = need!(places.as_mut());
                    let range = local_range!(location, kind.bytes(), places);
                    let value = need!(places.load_word(range));
                    word!(dst, kind.extend(value));
                },
                ByteOp::StoreLocal(src, bytes, location) => {
                    let places = need!(places.as_mut());
                    let range = local_range!(location, bytes, places);
                    let value = read!(src, bytes);
                    charge(pc, instructions, batch.as_mut())?;
                    places.store_word(range, value);
                },
                ByteOp::ClearLocal { location, len } => {
                    let places = need!(places.as_mut());
                    let range = local_range!(location, len, places);
                    charge(pc, instructions, batch.as_mut())?;
                    places.clear(range);
                },
                ByteOp::Jump(edge) => edge!(edge),
                ByteOp::Branch { cond, yes, no } => {
                    edge!(if read!(cond, 1) as u8 != 0 { yes } else { no })
                },
            }
        }
    }
}

pub(super) fn charge(
    pc: &mut u32,
    instructions: &mut u64,
    budget: Option<&mut crate::InstructionBatch<'_>>,
) -> Result<(), Fault> {
    crate::machine::exec::charge_instruction(
        pc,
        instructions,
        budget.map(crate::InstructionBatch::record_instruction),
    )
}

impl Scalar {
    fn as_i128(self, word: u64) -> i128 {
        let bits = self.extend(word);
        if self.signed {
            i128::from(bits as i64)
        } else {
            i128::from(bits)
        }
    }
}

impl Compare {
    fn eval(self, lhs: u64, rhs: u64) -> u64 {
        let lhs = self.kind.extend(lhs);
        let rhs = self.kind.extend(rhs);
        let ordering = if self.kind.signed {
            (lhs as i64).cmp(&(rhs as i64))
        } else {
            lhs.cmp(&rhs)
        };
        u64::from(self.op.test(ordering))
    }
}

fn fits_cast(from: Scalar, to: Scalar, bits: u64) -> bool {
    let narrowed = to.extend(bits);
    // Equal bit patterns can still denote distinct integers across signs.
    narrowed == bits && (from.signed == to.signed || bits <= i64::MAX as u64)
}

impl Alu {
    fn eval(self, lhs: u64, rhs: u64, checks: RuntimeCheckMode) -> Option<u64> {
        let result = self
            .op
            .integer((self.lhs_kind, lhs), (self.rhs_kind, rhs))
            .ok()?;
        if self.checked && checks != RuntimeCheckMode::OFF && result.overflowed {
            return None;
        }
        Some(if self.lhs_kind.signed {
            self.lhs_kind.sign_extend(u128::from(result.bits)) as u64
        } else {
            result.bits
        })
    }
}
