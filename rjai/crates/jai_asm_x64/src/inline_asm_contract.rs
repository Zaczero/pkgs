//! Canonical x64 inline-assembly register contracts and fixed-form metadata.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InlineAsmRegisterClass {
    Gpr,
    Vec,
    Str,
    Mask,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InlineAsmFixedRegister {
    A,
    B,
    C,
    D,
    Bp,
    Si,
    Di,
    Sp,
    Gpr(ExtendedGpr),
    Vec(u8),
}

/// One of the extended x86-64 general-purpose registers R8 through R15.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ExtendedGpr {
    R8 = 8,
    R9 = 9,
    R10 = 10,
    R11 = 11,
    R12 = 12,
    R13 = 13,
    R14 = 14,
    R15 = 15,
}

impl ExtendedGpr {
    pub(crate) fn from_number(number: u8) -> Option<Self> {
        Some(match number {
            8 => Self::R8,
            9 => Self::R9,
            10 => Self::R10,
            11 => Self::R11,
            12 => Self::R12,
            13 => Self::R13,
            14 => Self::R14,
            15 => Self::R15,
            _ => return None,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InlineAsmOperandRole {
    Use,
    Def,
    UseDef,
}

impl InlineAsmOperandRole {
    pub const fn reads(self) -> bool {
        matches!(self, Self::Use | Self::UseDef)
    }

    pub const fn writes(self) -> bool {
        matches!(self, Self::Def | Self::UseDef)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InlineAsmFixedOperandCondition {
    Always,
    Register,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InlineAsmFixedOperand {
    pub index: usize,
    pub register: InlineAsmFixedRegister,
    pub role: InlineAsmOperandRole,
    pub condition: InlineAsmFixedOperandCondition,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InlineAsmImplicitClobber {
    Register(InlineAsmFixedRegister),
    Flags,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InlineAsmFixedInstructionKind {
    Syscall,
    Lahf,
    Sahf,
    Rdtsc,
    Rdtscp,
    Rdpmc,
    Rdmsr,
    Wrmsr,
    Xgetbv,
    Xsetbv,
    Cpuid,
    Mul,
    Div,
    Idiv,
    Cbw,
    Cwde,
    Cdqe,
    Cwd,
    Cdq,
    Cqo,
    Cmpxchg,
    LockCmpxchg,
    Cmpxchg8b,
    LockCmpxchg8b,
    Cmpxchg16b,
    LockCmpxchg16b,
    In,
    Out,
    RepMovs,
    RepStos,
    RepeCmps,
    RepneCmps,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InlineAsmFixedOperandForm {
    pub operand_count: usize,
    pub operands: &'static [InlineAsmFixedOperand],
    /// Effects not carried by the explicit fixed-register operands in this
    /// form.
    pub implicit_clobbers: &'static [InlineAsmImplicitClobber],
}

impl InlineAsmFixedOperandForm {
    pub fn operand(
        &self,
        index: usize,
        is_register: bool,
    ) -> Option<&'static InlineAsmFixedOperand> {
        self.operands.iter().find(|operand| {
            operand.index == index
                && (operand.condition == InlineAsmFixedOperandCondition::Always || is_register)
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InlineAsmFixedInstruction {
    /// The base mnemonic used at the Jai parsing boundary.
    pub mnemonic: &'static str,
    pub kind: InlineAsmFixedInstructionKind,
    pub forms: &'static [InlineAsmFixedOperandForm],
    /// Effects of the instruction when no operands describe its fixed
    /// registers.
    pub bare_clobbers: &'static [InlineAsmImplicitClobber],
}

impl InlineAsmFixedInstruction {
    pub fn form(&self, operand_count: usize) -> Option<&'static InlineAsmFixedOperandForm> {
        // The syscall form fixes only the architectural prefix. Any further
        // operands name the caller's ABI registers, not encoded operands.
        let operand_count = match self.kind {
            InlineAsmFixedInstructionKind::Syscall => operand_count.min(SYSCALL_OPERANDS.len()),
            _ => operand_count,
        };
        self.forms
            .iter()
            .find(|form| form.operand_count == operand_count)
    }

    pub fn implicit_clobbers(&self, operand_count: usize) -> &'static [InlineAsmImplicitClobber] {
        if operand_count == 0 {
            self.bare_clobbers
        } else if let Some(form) = self.form(operand_count) {
            form.implicit_clobbers
        } else {
            &[]
        }
    }
}

const fn fixed(
    index: usize,
    register: InlineAsmFixedRegister,
    role: InlineAsmOperandRole,
) -> InlineAsmFixedOperand {
    InlineAsmFixedOperand {
        index,
        register,
        role,
        condition: InlineAsmFixedOperandCondition::Always,
    }
}

const fn fixed_if_register(
    index: usize,
    register: InlineAsmFixedRegister,
    role: InlineAsmOperandRole,
) -> InlineAsmFixedOperand {
    InlineAsmFixedOperand {
        index,
        register,
        role,
        condition: InlineAsmFixedOperandCondition::Register,
    }
}

const SYSCALL_BARE_CLOBBERS: &[InlineAsmImplicitClobber] = &[
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::C),
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::Gpr(ExtendedGpr::R11)),
];
const RAX_CLOBBER: &[InlineAsmImplicitClobber] = &[InlineAsmImplicitClobber::Register(
    InlineAsmFixedRegister::A,
)];
const RDX_CLOBBER: &[InlineAsmImplicitClobber] = &[InlineAsmImplicitClobber::Register(
    InlineAsmFixedRegister::D,
)];
const RAX_RDX_CLOBBERS: &[InlineAsmImplicitClobber] = &[
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::A),
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::D),
];
const RDTSCP_BARE_CLOBBERS: &[InlineAsmImplicitClobber] = &[
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::A),
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::D),
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::C),
];
const CPUID_BARE_CLOBBERS: &[InlineAsmImplicitClobber] = &[
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::A),
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::B),
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::C),
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::D),
];
const RDI_RSI_RCX_CLOBBERS: &[InlineAsmImplicitClobber] = &[
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::Di),
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::Si),
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::C),
];
const RDI_RCX_CLOBBERS: &[InlineAsmImplicitClobber] = &[
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::Di),
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::C),
];
const RAX_FLAGS_CLOBBERS: &[InlineAsmImplicitClobber] = &[
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::A),
    InlineAsmImplicitClobber::Flags,
];
const RAX_RDX_FLAGS_CLOBBERS: &[InlineAsmImplicitClobber] = &[
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::A),
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::D),
    InlineAsmImplicitClobber::Flags,
];
const RDX_FLAGS_CLOBBERS: &[InlineAsmImplicitClobber] = &[
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::D),
    InlineAsmImplicitClobber::Flags,
];
const FLAGS_CLOBBER: &[InlineAsmImplicitClobber] = &[InlineAsmImplicitClobber::Flags];
const RDI_RSI_RCX_FLAGS_CLOBBERS: &[InlineAsmImplicitClobber] = &[
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::Di),
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::Si),
    InlineAsmImplicitClobber::Register(InlineAsmFixedRegister::C),
    InlineAsmImplicitClobber::Flags,
];

const SYSCALL_OPERANDS: &[InlineAsmFixedOperand] = &[
    fixed(0, InlineAsmFixedRegister::C, InlineAsmOperandRole::Def),
    fixed(
        1,
        InlineAsmFixedRegister::Gpr(ExtendedGpr::R11),
        InlineAsmOperandRole::Def,
    ),
    fixed(2, InlineAsmFixedRegister::A, InlineAsmOperandRole::UseDef),
];
const RDTSC_OPERANDS: &[InlineAsmFixedOperand] = &[
    fixed(0, InlineAsmFixedRegister::A, InlineAsmOperandRole::Def),
    fixed(1, InlineAsmFixedRegister::D, InlineAsmOperandRole::Def),
];
const RDTSCP_OPERANDS: &[InlineAsmFixedOperand] = &[
    fixed(0, InlineAsmFixedRegister::A, InlineAsmOperandRole::Def),
    fixed(1, InlineAsmFixedRegister::D, InlineAsmOperandRole::Def),
    fixed(2, InlineAsmFixedRegister::C, InlineAsmOperandRole::Def),
];
const RDPMC_OPERANDS: &[InlineAsmFixedOperand] = &[
    fixed(0, InlineAsmFixedRegister::A, InlineAsmOperandRole::Def),
    fixed(1, InlineAsmFixedRegister::D, InlineAsmOperandRole::Def),
    fixed(2, InlineAsmFixedRegister::C, InlineAsmOperandRole::Use),
];
const RDMSR_OPERANDS: &[InlineAsmFixedOperand] = &[
    fixed(0, InlineAsmFixedRegister::D, InlineAsmOperandRole::Def),
    fixed(1, InlineAsmFixedRegister::A, InlineAsmOperandRole::Def),
    fixed(2, InlineAsmFixedRegister::C, InlineAsmOperandRole::Use),
];
const WRMSR_OPERANDS: &[InlineAsmFixedOperand] = &[
    fixed(0, InlineAsmFixedRegister::D, InlineAsmOperandRole::Use),
    fixed(1, InlineAsmFixedRegister::A, InlineAsmOperandRole::Use),
    fixed(2, InlineAsmFixedRegister::C, InlineAsmOperandRole::Use),
];
const XGETBV_OPERANDS: &[InlineAsmFixedOperand] = &[
    fixed(0, InlineAsmFixedRegister::A, InlineAsmOperandRole::Def),
    fixed(1, InlineAsmFixedRegister::D, InlineAsmOperandRole::Def),
    fixed(2, InlineAsmFixedRegister::C, InlineAsmOperandRole::Use),
];
const XSETBV_OPERANDS: &[InlineAsmFixedOperand] = &[
    fixed(0, InlineAsmFixedRegister::A, InlineAsmOperandRole::Use),
    fixed(1, InlineAsmFixedRegister::D, InlineAsmOperandRole::Use),
    fixed(2, InlineAsmFixedRegister::C, InlineAsmOperandRole::Use),
];
const CPUID_OPERANDS: &[InlineAsmFixedOperand] = &[
    fixed(0, InlineAsmFixedRegister::A, InlineAsmOperandRole::UseDef),
    fixed(1, InlineAsmFixedRegister::B, InlineAsmOperandRole::Def),
    fixed(2, InlineAsmFixedRegister::C, InlineAsmOperandRole::UseDef),
    fixed(3, InlineAsmFixedRegister::D, InlineAsmOperandRole::Def),
];
const ACCUMULATOR_USE_DEF: &[InlineAsmFixedOperand] = &[fixed(
    0,
    InlineAsmFixedRegister::A,
    InlineAsmOperandRole::UseDef,
)];
const MULTIPLY_3_OPERANDS: &[InlineAsmFixedOperand] = &[
    fixed(0, InlineAsmFixedRegister::D, InlineAsmOperandRole::Def),
    fixed(1, InlineAsmFixedRegister::A, InlineAsmOperandRole::UseDef),
];
const DIVIDE_3_OPERANDS: &[InlineAsmFixedOperand] = &[
    fixed(0, InlineAsmFixedRegister::D, InlineAsmOperandRole::UseDef),
    fixed(1, InlineAsmFixedRegister::A, InlineAsmOperandRole::UseDef),
];
const ACCUMULATOR_OPERANDS: &[InlineAsmFixedOperand] = &[
    fixed(0, InlineAsmFixedRegister::D, InlineAsmOperandRole::Def),
    fixed(1, InlineAsmFixedRegister::A, InlineAsmOperandRole::Use),
];
const ACCUMULATOR_EXTEND_OPERAND: &[InlineAsmFixedOperand] = &[fixed(
    0,
    InlineAsmFixedRegister::A,
    InlineAsmOperandRole::UseDef,
)];
const INPUT_PORT_OPERANDS: &[InlineAsmFixedOperand] = &[
    fixed(0, InlineAsmFixedRegister::A, InlineAsmOperandRole::Def),
    fixed_if_register(1, InlineAsmFixedRegister::D, InlineAsmOperandRole::Use),
];
const OUTPUT_PORT_OPERANDS: &[InlineAsmFixedOperand] = &[
    fixed_if_register(0, InlineAsmFixedRegister::D, InlineAsmOperandRole::Use),
    fixed(1, InlineAsmFixedRegister::A, InlineAsmOperandRole::Use),
];
const REP_MOVS_OPERANDS: &[InlineAsmFixedOperand] = &[
    fixed(0, InlineAsmFixedRegister::Di, InlineAsmOperandRole::UseDef),
    fixed(1, InlineAsmFixedRegister::Si, InlineAsmOperandRole::UseDef),
    fixed(2, InlineAsmFixedRegister::C, InlineAsmOperandRole::UseDef),
];
const REP_STOS_OPERANDS: &[InlineAsmFixedOperand] = &[
    fixed(0, InlineAsmFixedRegister::Di, InlineAsmOperandRole::UseDef),
    fixed(1, InlineAsmFixedRegister::A, InlineAsmOperandRole::Use),
    fixed(2, InlineAsmFixedRegister::C, InlineAsmOperandRole::UseDef),
];
const REP_CMPS_OPERANDS: &[InlineAsmFixedOperand] = &[
    fixed(0, InlineAsmFixedRegister::Di, InlineAsmOperandRole::UseDef),
    fixed(1, InlineAsmFixedRegister::Si, InlineAsmOperandRole::UseDef),
    fixed(2, InlineAsmFixedRegister::C, InlineAsmOperandRole::UseDef),
];
const EMPTY_OPERANDS: &[InlineAsmFixedOperand] = &[];

const fn fixed_form(
    operand_count: usize,
    operands: &'static [InlineAsmFixedOperand],
    implicit_clobbers: &'static [InlineAsmImplicitClobber],
) -> InlineAsmFixedOperandForm {
    InlineAsmFixedOperandForm {
        operand_count,
        operands,
        implicit_clobbers,
    }
}

const SYSCALL_FORMS: &[InlineAsmFixedOperandForm] = &[
    fixed_form(0, EMPTY_OPERANDS, EMPTY_OPERANDS_CLOBBERS),
    fixed_form(
        SYSCALL_OPERANDS.len(),
        SYSCALL_OPERANDS,
        EMPTY_OPERANDS_CLOBBERS,
    ),
];
const RDTSC_FORMS: &[InlineAsmFixedOperandForm] =
    &[fixed_form(2, RDTSC_OPERANDS, EMPTY_OPERANDS_CLOBBERS)];
const RDTSCP_FORMS: &[InlineAsmFixedOperandForm] =
    &[fixed_form(3, RDTSCP_OPERANDS, EMPTY_OPERANDS_CLOBBERS)];
const RDPMC_FORMS: &[InlineAsmFixedOperandForm] =
    &[fixed_form(3, RDPMC_OPERANDS, EMPTY_OPERANDS_CLOBBERS)];
const RDMSR_FORMS: &[InlineAsmFixedOperandForm] =
    &[fixed_form(3, RDMSR_OPERANDS, EMPTY_OPERANDS_CLOBBERS)];
const WRMSR_FORMS: &[InlineAsmFixedOperandForm] =
    &[fixed_form(3, WRMSR_OPERANDS, EMPTY_OPERANDS_CLOBBERS)];
const XGETBV_FORMS: &[InlineAsmFixedOperandForm] =
    &[fixed_form(3, XGETBV_OPERANDS, EMPTY_OPERANDS_CLOBBERS)];
const XSETBV_FORMS: &[InlineAsmFixedOperandForm] =
    &[fixed_form(3, XSETBV_OPERANDS, EMPTY_OPERANDS_CLOBBERS)];
const CPUID_FORMS: &[InlineAsmFixedOperandForm] =
    &[fixed_form(4, CPUID_OPERANDS, EMPTY_OPERANDS_CLOBBERS)];
const MUL_FORMS: &[InlineAsmFixedOperandForm] = &[
    fixed_form(2, ACCUMULATOR_USE_DEF, RDX_FLAGS_CLOBBERS),
    fixed_form(3, MULTIPLY_3_OPERANDS, FLAGS_CLOBBER),
];
const DIV_FORMS: &[InlineAsmFixedOperandForm] = &[
    fixed_form(2, ACCUMULATOR_USE_DEF, RDX_FLAGS_CLOBBERS),
    fixed_form(3, DIVIDE_3_OPERANDS, FLAGS_CLOBBER),
];
const CBW_FORMS: &[InlineAsmFixedOperandForm] = &[fixed_form(
    1,
    ACCUMULATOR_EXTEND_OPERAND,
    EMPTY_OPERANDS_CLOBBERS,
)];
const CWD_FORMS: &[InlineAsmFixedOperandForm] =
    &[fixed_form(2, ACCUMULATOR_OPERANDS, EMPTY_OPERANDS_CLOBBERS)];
const CMPXCHG_FORMS: &[InlineAsmFixedOperandForm] =
    &[fixed_form(2, EMPTY_OPERANDS, RAX_FLAGS_CLOBBERS)];
const CMPXCHG8B_FORMS: &[InlineAsmFixedOperandForm] =
    &[fixed_form(1, EMPTY_OPERANDS, RAX_RDX_FLAGS_CLOBBERS)];
const INPUT_FORMS: &[InlineAsmFixedOperandForm] =
    &[fixed_form(2, INPUT_PORT_OPERANDS, EMPTY_OPERANDS_CLOBBERS)];
const OUTPUT_FORMS: &[InlineAsmFixedOperandForm] =
    &[fixed_form(2, OUTPUT_PORT_OPERANDS, EMPTY_OPERANDS_CLOBBERS)];
const REP_MOVS_FORMS: &[InlineAsmFixedOperandForm] =
    &[fixed_form(3, REP_MOVS_OPERANDS, EMPTY_OPERANDS_CLOBBERS)];
const REP_STOS_FORMS: &[InlineAsmFixedOperandForm] =
    &[fixed_form(3, REP_STOS_OPERANDS, EMPTY_OPERANDS_CLOBBERS)];
const REP_CMPS_FORMS: &[InlineAsmFixedOperandForm] =
    &[fixed_form(3, REP_CMPS_OPERANDS, FLAGS_CLOBBER)];
const REPNE_CMPS_FORMS: &[InlineAsmFixedOperandForm] =
    &[fixed_form(3, REP_CMPS_OPERANDS, FLAGS_CLOBBER)];
const LAHF_FORMS: &[InlineAsmFixedOperandForm] =
    &[fixed_form(0, EMPTY_OPERANDS, EMPTY_OPERANDS_CLOBBERS)];
const SAHF_FORMS: &[InlineAsmFixedOperandForm] =
    &[fixed_form(0, EMPTY_OPERANDS, EMPTY_OPERANDS_CLOBBERS)];
const EMPTY_OPERANDS_CLOBBERS: &[InlineAsmImplicitClobber] = &[];

pub const INLINE_ASM_FIXED_INSTRUCTIONS: &[InlineAsmFixedInstruction] = &[
    InlineAsmFixedInstruction {
        mnemonic: "syscall",
        kind: InlineAsmFixedInstructionKind::Syscall,
        forms: SYSCALL_FORMS,
        bare_clobbers: SYSCALL_BARE_CLOBBERS,
    },
    InlineAsmFixedInstruction {
        mnemonic: "lahf",
        kind: InlineAsmFixedInstructionKind::Lahf,
        forms: LAHF_FORMS,
        bare_clobbers: RAX_CLOBBER,
    },
    InlineAsmFixedInstruction {
        mnemonic: "sahf",
        kind: InlineAsmFixedInstructionKind::Sahf,
        forms: SAHF_FORMS,
        bare_clobbers: FLAGS_CLOBBER,
    },
    InlineAsmFixedInstruction {
        mnemonic: "rdtsc",
        kind: InlineAsmFixedInstructionKind::Rdtsc,
        forms: RDTSC_FORMS,
        bare_clobbers: RAX_RDX_CLOBBERS,
    },
    InlineAsmFixedInstruction {
        mnemonic: "rdtscp",
        kind: InlineAsmFixedInstructionKind::Rdtscp,
        forms: RDTSCP_FORMS,
        bare_clobbers: RDTSCP_BARE_CLOBBERS,
    },
    InlineAsmFixedInstruction {
        mnemonic: "rdpmc",
        kind: InlineAsmFixedInstructionKind::Rdpmc,
        forms: RDPMC_FORMS,
        bare_clobbers: RAX_RDX_CLOBBERS,
    },
    InlineAsmFixedInstruction {
        mnemonic: "rdmsr",
        kind: InlineAsmFixedInstructionKind::Rdmsr,
        forms: RDMSR_FORMS,
        bare_clobbers: RAX_RDX_CLOBBERS,
    },
    InlineAsmFixedInstruction {
        mnemonic: "wrmsr",
        kind: InlineAsmFixedInstructionKind::Wrmsr,
        forms: WRMSR_FORMS,
        bare_clobbers: EMPTY_OPERANDS_CLOBBERS,
    },
    InlineAsmFixedInstruction {
        mnemonic: "xgetbv",
        kind: InlineAsmFixedInstructionKind::Xgetbv,
        forms: XGETBV_FORMS,
        bare_clobbers: RAX_RDX_CLOBBERS,
    },
    InlineAsmFixedInstruction {
        mnemonic: "xsetbv",
        kind: InlineAsmFixedInstructionKind::Xsetbv,
        forms: XSETBV_FORMS,
        bare_clobbers: EMPTY_OPERANDS_CLOBBERS,
    },
    InlineAsmFixedInstruction {
        mnemonic: "cpuid",
        kind: InlineAsmFixedInstructionKind::Cpuid,
        forms: CPUID_FORMS,
        bare_clobbers: CPUID_BARE_CLOBBERS,
    },
    InlineAsmFixedInstruction {
        mnemonic: "mul",
        kind: InlineAsmFixedInstructionKind::Mul,
        forms: MUL_FORMS,
        bare_clobbers: RAX_RDX_FLAGS_CLOBBERS,
    },
    InlineAsmFixedInstruction {
        mnemonic: "div",
        kind: InlineAsmFixedInstructionKind::Div,
        forms: DIV_FORMS,
        bare_clobbers: RAX_RDX_FLAGS_CLOBBERS,
    },
    InlineAsmFixedInstruction {
        mnemonic: "idiv",
        kind: InlineAsmFixedInstructionKind::Idiv,
        forms: DIV_FORMS,
        bare_clobbers: RAX_RDX_FLAGS_CLOBBERS,
    },
    InlineAsmFixedInstruction {
        mnemonic: "cbw",
        kind: InlineAsmFixedInstructionKind::Cbw,
        forms: CBW_FORMS,
        bare_clobbers: RAX_CLOBBER,
    },
    InlineAsmFixedInstruction {
        mnemonic: "cwde",
        kind: InlineAsmFixedInstructionKind::Cwde,
        forms: CBW_FORMS,
        bare_clobbers: RAX_CLOBBER,
    },
    InlineAsmFixedInstruction {
        mnemonic: "cdqe",
        kind: InlineAsmFixedInstructionKind::Cdqe,
        forms: CBW_FORMS,
        bare_clobbers: RAX_CLOBBER,
    },
    InlineAsmFixedInstruction {
        mnemonic: "cwd",
        kind: InlineAsmFixedInstructionKind::Cwd,
        forms: CWD_FORMS,
        bare_clobbers: RDX_CLOBBER,
    },
    InlineAsmFixedInstruction {
        mnemonic: "cdq",
        kind: InlineAsmFixedInstructionKind::Cdq,
        forms: CWD_FORMS,
        bare_clobbers: RDX_CLOBBER,
    },
    InlineAsmFixedInstruction {
        mnemonic: "cqo",
        kind: InlineAsmFixedInstructionKind::Cqo,
        forms: CWD_FORMS,
        bare_clobbers: RDX_CLOBBER,
    },
    InlineAsmFixedInstruction {
        mnemonic: "cmpxchg",
        kind: InlineAsmFixedInstructionKind::Cmpxchg,
        forms: CMPXCHG_FORMS,
        bare_clobbers: RAX_FLAGS_CLOBBERS,
    },
    InlineAsmFixedInstruction {
        mnemonic: "lock_cmpxchg",
        kind: InlineAsmFixedInstructionKind::LockCmpxchg,
        forms: CMPXCHG_FORMS,
        bare_clobbers: RAX_FLAGS_CLOBBERS,
    },
    InlineAsmFixedInstruction {
        mnemonic: "cmpxchg8b",
        kind: InlineAsmFixedInstructionKind::Cmpxchg8b,
        forms: CMPXCHG8B_FORMS,
        bare_clobbers: RAX_RDX_FLAGS_CLOBBERS,
    },
    InlineAsmFixedInstruction {
        mnemonic: "lock_cmpxchg8b",
        kind: InlineAsmFixedInstructionKind::LockCmpxchg8b,
        forms: CMPXCHG8B_FORMS,
        bare_clobbers: RAX_RDX_FLAGS_CLOBBERS,
    },
    InlineAsmFixedInstruction {
        mnemonic: "cmpxchg16b",
        kind: InlineAsmFixedInstructionKind::Cmpxchg16b,
        forms: CMPXCHG8B_FORMS,
        bare_clobbers: RAX_RDX_FLAGS_CLOBBERS,
    },
    InlineAsmFixedInstruction {
        mnemonic: "lock_cmpxchg16b",
        kind: InlineAsmFixedInstructionKind::LockCmpxchg16b,
        forms: CMPXCHG8B_FORMS,
        bare_clobbers: RAX_RDX_FLAGS_CLOBBERS,
    },
    InlineAsmFixedInstruction {
        mnemonic: "in",
        kind: InlineAsmFixedInstructionKind::In,
        forms: INPUT_FORMS,
        bare_clobbers: RAX_CLOBBER,
    },
    InlineAsmFixedInstruction {
        mnemonic: "out",
        kind: InlineAsmFixedInstructionKind::Out,
        forms: OUTPUT_FORMS,
        bare_clobbers: EMPTY_OPERANDS_CLOBBERS,
    },
    InlineAsmFixedInstruction {
        mnemonic: "rep_movs",
        kind: InlineAsmFixedInstructionKind::RepMovs,
        forms: REP_MOVS_FORMS,
        bare_clobbers: RDI_RSI_RCX_CLOBBERS,
    },
    InlineAsmFixedInstruction {
        mnemonic: "rep_stos",
        kind: InlineAsmFixedInstructionKind::RepStos,
        forms: REP_STOS_FORMS,
        bare_clobbers: RDI_RCX_CLOBBERS,
    },
    InlineAsmFixedInstruction {
        mnemonic: "repe_cmps",
        kind: InlineAsmFixedInstructionKind::RepeCmps,
        forms: REP_CMPS_FORMS,
        bare_clobbers: RDI_RSI_RCX_FLAGS_CLOBBERS,
    },
    InlineAsmFixedInstruction {
        mnemonic: "repne_cmps",
        kind: InlineAsmFixedInstructionKind::RepneCmps,
        forms: REPNE_CMPS_FORMS,
        bare_clobbers: RDI_RSI_RCX_FLAGS_CLOBBERS,
    },
];

/// Resolve a source mnemonic to the architectural fixed-register descriptor.
/// This is the only string-to-descriptor mapping; later compiler phases carry
/// the typed descriptor on the JIR statement.
pub fn inline_asm_fixed_instruction(mnemonic: &str) -> Option<&'static InlineAsmFixedInstruction> {
    let base = mnemonic.split(['.', '?']).next().unwrap_or(mnemonic);
    INLINE_ASM_FIXED_INSTRUCTIONS
        .iter()
        .find(|instruction| instruction.mnemonic.eq_ignore_ascii_case(base))
}

impl std::fmt::Display for InlineAsmFixedRegister {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::A => formatter.write_str("rax"),
            Self::B => formatter.write_str("rbx"),
            Self::C => formatter.write_str("rcx"),
            Self::D => formatter.write_str("rdx"),
            Self::Bp => formatter.write_str("rbp"),
            Self::Si => formatter.write_str("rsi"),
            Self::Di => formatter.write_str("rdi"),
            Self::Sp => formatter.write_str("rsp"),
            Self::Gpr(register) => write!(formatter, "r{}", *register as u8),
            Self::Vec(index) => write!(formatter, "xmm{index}"),
        }
    }
}

#[cfg(test)]
mod tests;
