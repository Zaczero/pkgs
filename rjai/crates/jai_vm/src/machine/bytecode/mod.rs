//! Compact scalar bytecode. Its index is the decoded interpreter PC, so every
//! unsupported operation and failed fast-path precondition can be replayed
//! at the exact original instruction without a second source map.
#![forbid(unsafe_code)]

mod compile;
mod run;
mod trace;
use jai_base::scalar::IntRepr;
use jai_jir::{BinaryOp, CompareOp};
pub(super) use run::{Transfer, TransferWord, extend};
use trace::{TraceGroup, TraceStep};

pub(super) struct CompiledFunction {
    ops: Box<[ByteOp]>,
    constants: Box<[u64]>,
    edges: Box<[Edge]>,
    locations: Box<[Location]>,
    comparisons: Box<[ComparisonBranch]>,
    calls: Box<[DirectCall]>,
    descriptors: Box<[DescriptorAccess]>,
    trace_groups: Box<[TraceGroup]>,
}

pub(super) struct DirectCall {
    pub(super) function: u32,
    pub(super) arguments: Box<[(Reg, u8)]>,
}

type Reg = u16;
const SCRATCH: Reg = Reg::MAX;

pub(super) fn register_extent(size: usize) -> bool {
    size.is_multiple_of(8) && size / 8 <= usize::from(SCRATCH)
}

#[derive(Clone, Copy)]
struct Scalar {
    bytes: u8,
    signed: bool,
}

impl Scalar {
    fn extend(self, word: u64) -> u64 {
        let shift = 64 - u32::from(self.bytes) * 8;
        let word = word << shift;
        if self.signed {
            ((word as i64) >> shift) as u64
        } else {
            word >> shift
        }
    }
}

/// Keep bool and u8 distinct in fused reads. A bool always observes one
/// byte, while the other scalars can use their regular register extension.
#[derive(Clone, Copy)]
enum LoadLayout {
    Bool,
    Scalar(Scalar),
}

impl LoadLayout {
    fn bytes(self) -> u8 {
        match self {
            Self::Bool => 1,
            Self::Scalar(scalar) => scalar.bytes,
        }
    }

    fn extend(self, word: u64) -> u64 {
        match self {
            Self::Bool => u64::from(word as u8 != 0),
            Self::Scalar(scalar) => scalar.extend(word),
        }
    }
}

#[derive(Clone, Copy)]
struct Alu {
    op: BinaryOp,
    dst: Reg,
    lhs: Reg,
    rhs: Reg,
    lhs_kind: IntRepr,
    rhs_kind: IntRepr,
    checked: bool,
}

#[derive(Clone, Copy)]
struct Compare {
    op: CompareOp,
    dst: Reg,
    lhs: Reg,
    rhs: Reg,
    kind: Scalar,
}

#[derive(Clone, Copy)]
struct ComparisonBranch {
    compare: Compare,
    yes: u32,
    no: u32,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WindowBase {
    Frame(u16),
    Register(Reg),
}

#[derive(Clone, Copy)]
struct WindowPlace {
    base: WindowBase,
    offset: u32,
}

#[derive(Clone, Copy)]
struct Location {
    allocation: super::decode::PrivateAllocation,
    offset: u64,
    index: Option<(Reg, Scalar, u64)>,
}

#[derive(Clone, Copy)]
struct DescriptorAccess {
    count: WindowPlace,
    data_offset: u32,
    index: Reg,
    width: Scalar,
    pointer: Reg,
    stride: u64,
    value: Reg,
    kind: LoadLayout,
}

struct Edge {
    target: u32,
    /// Original inputs must all be plain or storage words before the first move is committed.
    inputs: Box<[Reg]>,
    /// Schedule can use `SCRATCH` to break one cycle at a time.
    schedule: Box<[(Reg, Reg)]>,
}

#[derive(Clone, Copy)]
#[repr(u8)]
enum ByteOp {
    TraceGroup(u32),
    CheckIndex(Reg, Scalar, u64),
    CheckNonzero(Reg, u8),
    DescriptorLoad(u32),
    DescriptorStore(u32),
    Fallback,
    CallDirect(u32),
    Return0,
    Return1(Reg, u8),
    Const(Reg, u32),
    Move(Reg, Reg, u8),
    Select {
        dst: Reg,
        cond: Reg,
        yes: Reg,
        no: Reg,
        bytes: u8,
    },
    Alu(Alu),
    Logic(BinaryOp, Reg, Reg, Reg),
    Compare(Compare),
    CompareBranch(u32),
    IntCast {
        dst: Reg,
        src: Reg,
        from: Scalar,
        to: Scalar,
        checked: bool,
    },
    IntToBool(Reg, Reg, Scalar),
    PointerMask {
        dst: Reg,
        pointer: Reg,
        mask: Reg,
    },
    PointerOffset {
        dst: Reg,
        base: Reg,
        index: Reg,
        kind: Scalar,
        subtract: bool,
        stride: u32,
    },
    LoadWindow(WindowPlace, Reg, LoadLayout),
    LoadPointerWindow(WindowPlace, Reg),
    /// Consecutive field stores share one admitted allocation; each preserves
    /// its own source PC, budget charge and partial-completion semantics.
    StoreFields(WindowPlace, Reg, u8, u8),
    LoadLocal(Reg, LoadLayout, u32),
    StoreLocal(Reg, u8, u32),
    ClearLocal {
        location: u32,
        len: u32,
    },
    Jump(u32),
    Branch {
        cond: Reg,
        yes: u32,
        no: u32,
    },
}

const _: () = assert!(size_of::<ByteOp>() <= 16);

#[cfg(test)]
impl CompiledFunction {
    pub(in crate::machine) fn branch_edges_at(&self, pc: usize) -> Option<(u32, u32)> {
        match self.ops[pc] {
            ByteOp::CompareBranch(index) => {
                let branch = self.comparisons[index as usize];
                Some((branch.yes, branch.no))
            },
            ByteOp::Branch { yes, no, .. } => Some((yes, no)),
            _ => None,
        }
    }

    pub(in crate::machine) fn fused_sites(&self) -> (usize, usize) {
        (self.trace_groups.len(), self.descriptors.len())
    }
}
