use super::*;

macro_rules! operand {
    ($index:expr, $register:expr, $role:expr) => {
        InlineAsmFixedOperand {
            index: $index,
            register: $register,
            role: $role,
            condition: InlineAsmFixedOperandCondition::Always,
        }
    };
    ($index:expr, $register:expr, $role:expr, register) => {
        InlineAsmFixedOperand {
            index: $index,
            register: $register,
            role: $role,
            condition: InlineAsmFixedOperandCondition::Register,
        }
    };
}

macro_rules! register {
    ($register:expr) => {
        InlineAsmImplicitClobber::Register($register)
    };
}

// Snapshot of the fixed-register contract. Intentional differences from
// the former per-crate tables are: RAX is UseDef for syscall; CPUID's EAX
// and ECX are UseDef; accumulator and repeated-string roles now distinguish
// inputs from outputs; ordinary CMPXCHG no longer clobbers RDX; REP_STOS no
// longer clobbers RSI; and IN, LAHF, REP_MOVS and REP_STOS do not claim to
// change flags.
const FIXED_INSTRUCTION_SNAPSHOT: &[InlineAsmFixedInstruction] = &[
    InlineAsmFixedInstruction {
        mnemonic: "syscall",
        kind: InlineAsmFixedInstructionKind::Syscall,
        forms: &[
            InlineAsmFixedOperandForm {
                operand_count: 0,
                operands: &[],
                implicit_clobbers: &[],
            },
            InlineAsmFixedOperandForm {
                operand_count: 3,
                operands: &[
                    operand!(0, InlineAsmFixedRegister::C, InlineAsmOperandRole::Def),
                    operand!(
                        1,
                        InlineAsmFixedRegister::Gpr(ExtendedGpr::R11),
                        InlineAsmOperandRole::Def
                    ),
                    operand!(2, InlineAsmFixedRegister::A, InlineAsmOperandRole::UseDef),
                ],
                implicit_clobbers: &[],
            },
        ],
        bare_clobbers: &[
            register!(InlineAsmFixedRegister::C),
            register!(InlineAsmFixedRegister::Gpr(ExtendedGpr::R11)),
        ],
    },
    InlineAsmFixedInstruction {
        mnemonic: "lahf",
        kind: InlineAsmFixedInstructionKind::Lahf,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 0,
            operands: &[],
            implicit_clobbers: &[],
        }],
        bare_clobbers: &[register!(InlineAsmFixedRegister::A)],
    },
    InlineAsmFixedInstruction {
        mnemonic: "sahf",
        kind: InlineAsmFixedInstructionKind::Sahf,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 0,
            operands: &[],
            implicit_clobbers: &[],
        }],
        bare_clobbers: &[InlineAsmImplicitClobber::Flags],
    },
    InlineAsmFixedInstruction {
        mnemonic: "rdtsc",
        kind: InlineAsmFixedInstructionKind::Rdtsc,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 2,
            operands: &[
                operand!(0, InlineAsmFixedRegister::A, InlineAsmOperandRole::Def),
                operand!(1, InlineAsmFixedRegister::D, InlineAsmOperandRole::Def),
            ],
            implicit_clobbers: &[],
        }],
        bare_clobbers: &[
            register!(InlineAsmFixedRegister::A),
            register!(InlineAsmFixedRegister::D),
        ],
    },
    InlineAsmFixedInstruction {
        mnemonic: "rdtscp",
        kind: InlineAsmFixedInstructionKind::Rdtscp,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 3,
            operands: &[
                operand!(0, InlineAsmFixedRegister::A, InlineAsmOperandRole::Def),
                operand!(1, InlineAsmFixedRegister::D, InlineAsmOperandRole::Def),
                operand!(2, InlineAsmFixedRegister::C, InlineAsmOperandRole::Def),
            ],
            implicit_clobbers: &[],
        }],
        bare_clobbers: &[
            register!(InlineAsmFixedRegister::A),
            register!(InlineAsmFixedRegister::D),
            register!(InlineAsmFixedRegister::C),
        ],
    },
    InlineAsmFixedInstruction {
        mnemonic: "rdpmc",
        kind: InlineAsmFixedInstructionKind::Rdpmc,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 3,
            operands: &[
                operand!(0, InlineAsmFixedRegister::A, InlineAsmOperandRole::Def),
                operand!(1, InlineAsmFixedRegister::D, InlineAsmOperandRole::Def),
                operand!(2, InlineAsmFixedRegister::C, InlineAsmOperandRole::Use),
            ],
            implicit_clobbers: &[],
        }],
        bare_clobbers: &[
            register!(InlineAsmFixedRegister::A),
            register!(InlineAsmFixedRegister::D),
        ],
    },
    InlineAsmFixedInstruction {
        mnemonic: "rdmsr",
        kind: InlineAsmFixedInstructionKind::Rdmsr,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 3,
            operands: &[
                operand!(0, InlineAsmFixedRegister::D, InlineAsmOperandRole::Def),
                operand!(1, InlineAsmFixedRegister::A, InlineAsmOperandRole::Def),
                operand!(2, InlineAsmFixedRegister::C, InlineAsmOperandRole::Use),
            ],
            implicit_clobbers: &[],
        }],
        bare_clobbers: &[
            register!(InlineAsmFixedRegister::A),
            register!(InlineAsmFixedRegister::D),
        ],
    },
    InlineAsmFixedInstruction {
        mnemonic: "wrmsr",
        kind: InlineAsmFixedInstructionKind::Wrmsr,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 3,
            operands: &[
                operand!(0, InlineAsmFixedRegister::D, InlineAsmOperandRole::Use),
                operand!(1, InlineAsmFixedRegister::A, InlineAsmOperandRole::Use),
                operand!(2, InlineAsmFixedRegister::C, InlineAsmOperandRole::Use),
            ],
            implicit_clobbers: &[],
        }],
        bare_clobbers: &[],
    },
    InlineAsmFixedInstruction {
        mnemonic: "xgetbv",
        kind: InlineAsmFixedInstructionKind::Xgetbv,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 3,
            operands: &[
                operand!(0, InlineAsmFixedRegister::A, InlineAsmOperandRole::Def),
                operand!(1, InlineAsmFixedRegister::D, InlineAsmOperandRole::Def),
                operand!(2, InlineAsmFixedRegister::C, InlineAsmOperandRole::Use),
            ],
            implicit_clobbers: &[],
        }],
        bare_clobbers: &[
            register!(InlineAsmFixedRegister::A),
            register!(InlineAsmFixedRegister::D),
        ],
    },
    InlineAsmFixedInstruction {
        mnemonic: "xsetbv",
        kind: InlineAsmFixedInstructionKind::Xsetbv,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 3,
            operands: &[
                operand!(0, InlineAsmFixedRegister::A, InlineAsmOperandRole::Use),
                operand!(1, InlineAsmFixedRegister::D, InlineAsmOperandRole::Use),
                operand!(2, InlineAsmFixedRegister::C, InlineAsmOperandRole::Use),
            ],
            implicit_clobbers: &[],
        }],
        bare_clobbers: &[],
    },
    InlineAsmFixedInstruction {
        mnemonic: "cpuid",
        kind: InlineAsmFixedInstructionKind::Cpuid,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 4,
            operands: &[
                operand!(0, InlineAsmFixedRegister::A, InlineAsmOperandRole::UseDef),
                operand!(1, InlineAsmFixedRegister::B, InlineAsmOperandRole::Def),
                operand!(2, InlineAsmFixedRegister::C, InlineAsmOperandRole::UseDef),
                operand!(3, InlineAsmFixedRegister::D, InlineAsmOperandRole::Def),
            ],
            implicit_clobbers: &[],
        }],
        bare_clobbers: &[
            register!(InlineAsmFixedRegister::A),
            register!(InlineAsmFixedRegister::B),
            register!(InlineAsmFixedRegister::C),
            register!(InlineAsmFixedRegister::D),
        ],
    },
    InlineAsmFixedInstruction {
        mnemonic: "mul",
        kind: InlineAsmFixedInstructionKind::Mul,
        forms: &[
            InlineAsmFixedOperandForm {
                operand_count: 2,
                operands: &[operand!(
                    0,
                    InlineAsmFixedRegister::A,
                    InlineAsmOperandRole::UseDef
                )],
                implicit_clobbers: &[
                    register!(InlineAsmFixedRegister::D),
                    InlineAsmImplicitClobber::Flags,
                ],
            },
            InlineAsmFixedOperandForm {
                operand_count: 3,
                operands: &[
                    operand!(0, InlineAsmFixedRegister::D, InlineAsmOperandRole::Def),
                    operand!(1, InlineAsmFixedRegister::A, InlineAsmOperandRole::UseDef),
                ],
                implicit_clobbers: &[InlineAsmImplicitClobber::Flags],
            },
        ],
        bare_clobbers: &[
            register!(InlineAsmFixedRegister::A),
            register!(InlineAsmFixedRegister::D),
            InlineAsmImplicitClobber::Flags,
        ],
    },
    InlineAsmFixedInstruction {
        mnemonic: "div",
        kind: InlineAsmFixedInstructionKind::Div,
        forms: &[
            InlineAsmFixedOperandForm {
                operand_count: 2,
                operands: &[operand!(
                    0,
                    InlineAsmFixedRegister::A,
                    InlineAsmOperandRole::UseDef
                )],
                implicit_clobbers: &[
                    register!(InlineAsmFixedRegister::D),
                    InlineAsmImplicitClobber::Flags,
                ],
            },
            InlineAsmFixedOperandForm {
                operand_count: 3,
                operands: &[
                    operand!(0, InlineAsmFixedRegister::D, InlineAsmOperandRole::UseDef),
                    operand!(1, InlineAsmFixedRegister::A, InlineAsmOperandRole::UseDef),
                ],
                implicit_clobbers: &[InlineAsmImplicitClobber::Flags],
            },
        ],
        bare_clobbers: &[
            register!(InlineAsmFixedRegister::A),
            register!(InlineAsmFixedRegister::D),
            InlineAsmImplicitClobber::Flags,
        ],
    },
    InlineAsmFixedInstruction {
        mnemonic: "idiv",
        kind: InlineAsmFixedInstructionKind::Idiv,
        forms: &[
            InlineAsmFixedOperandForm {
                operand_count: 2,
                operands: &[operand!(
                    0,
                    InlineAsmFixedRegister::A,
                    InlineAsmOperandRole::UseDef
                )],
                implicit_clobbers: &[
                    register!(InlineAsmFixedRegister::D),
                    InlineAsmImplicitClobber::Flags,
                ],
            },
            InlineAsmFixedOperandForm {
                operand_count: 3,
                operands: &[
                    operand!(0, InlineAsmFixedRegister::D, InlineAsmOperandRole::UseDef),
                    operand!(1, InlineAsmFixedRegister::A, InlineAsmOperandRole::UseDef),
                ],
                implicit_clobbers: &[InlineAsmImplicitClobber::Flags],
            },
        ],
        bare_clobbers: &[
            register!(InlineAsmFixedRegister::A),
            register!(InlineAsmFixedRegister::D),
            InlineAsmImplicitClobber::Flags,
        ],
    },
    InlineAsmFixedInstruction {
        mnemonic: "cbw",
        kind: InlineAsmFixedInstructionKind::Cbw,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 1,
            operands: &[operand!(
                0,
                InlineAsmFixedRegister::A,
                InlineAsmOperandRole::UseDef
            )],
            implicit_clobbers: &[],
        }],
        bare_clobbers: &[register!(InlineAsmFixedRegister::A)],
    },
    InlineAsmFixedInstruction {
        mnemonic: "cwde",
        kind: InlineAsmFixedInstructionKind::Cwde,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 1,
            operands: &[operand!(
                0,
                InlineAsmFixedRegister::A,
                InlineAsmOperandRole::UseDef
            )],
            implicit_clobbers: &[],
        }],
        bare_clobbers: &[register!(InlineAsmFixedRegister::A)],
    },
    InlineAsmFixedInstruction {
        mnemonic: "cdqe",
        kind: InlineAsmFixedInstructionKind::Cdqe,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 1,
            operands: &[operand!(
                0,
                InlineAsmFixedRegister::A,
                InlineAsmOperandRole::UseDef
            )],
            implicit_clobbers: &[],
        }],
        bare_clobbers: &[register!(InlineAsmFixedRegister::A)],
    },
    InlineAsmFixedInstruction {
        mnemonic: "cwd",
        kind: InlineAsmFixedInstructionKind::Cwd,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 2,
            operands: &[
                operand!(0, InlineAsmFixedRegister::D, InlineAsmOperandRole::Def),
                operand!(1, InlineAsmFixedRegister::A, InlineAsmOperandRole::Use),
            ],
            implicit_clobbers: &[],
        }],
        bare_clobbers: &[register!(InlineAsmFixedRegister::D)],
    },
    InlineAsmFixedInstruction {
        mnemonic: "cdq",
        kind: InlineAsmFixedInstructionKind::Cdq,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 2,
            operands: &[
                operand!(0, InlineAsmFixedRegister::D, InlineAsmOperandRole::Def),
                operand!(1, InlineAsmFixedRegister::A, InlineAsmOperandRole::Use),
            ],
            implicit_clobbers: &[],
        }],
        bare_clobbers: &[register!(InlineAsmFixedRegister::D)],
    },
    InlineAsmFixedInstruction {
        mnemonic: "cqo",
        kind: InlineAsmFixedInstructionKind::Cqo,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 2,
            operands: &[
                operand!(0, InlineAsmFixedRegister::D, InlineAsmOperandRole::Def),
                operand!(1, InlineAsmFixedRegister::A, InlineAsmOperandRole::Use),
            ],
            implicit_clobbers: &[],
        }],
        bare_clobbers: &[register!(InlineAsmFixedRegister::D)],
    },
    InlineAsmFixedInstruction {
        mnemonic: "cmpxchg",
        kind: InlineAsmFixedInstructionKind::Cmpxchg,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 2,
            operands: &[],
            implicit_clobbers: &[
                register!(InlineAsmFixedRegister::A),
                InlineAsmImplicitClobber::Flags,
            ],
        }],
        bare_clobbers: &[
            register!(InlineAsmFixedRegister::A),
            InlineAsmImplicitClobber::Flags,
        ],
    },
    InlineAsmFixedInstruction {
        mnemonic: "lock_cmpxchg",
        kind: InlineAsmFixedInstructionKind::LockCmpxchg,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 2,
            operands: &[],
            implicit_clobbers: &[
                register!(InlineAsmFixedRegister::A),
                InlineAsmImplicitClobber::Flags,
            ],
        }],
        bare_clobbers: &[
            register!(InlineAsmFixedRegister::A),
            InlineAsmImplicitClobber::Flags,
        ],
    },
    InlineAsmFixedInstruction {
        mnemonic: "cmpxchg8b",
        kind: InlineAsmFixedInstructionKind::Cmpxchg8b,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 1,
            operands: &[],
            implicit_clobbers: &[
                register!(InlineAsmFixedRegister::A),
                register!(InlineAsmFixedRegister::D),
                InlineAsmImplicitClobber::Flags,
            ],
        }],
        bare_clobbers: &[
            register!(InlineAsmFixedRegister::A),
            register!(InlineAsmFixedRegister::D),
            InlineAsmImplicitClobber::Flags,
        ],
    },
    InlineAsmFixedInstruction {
        mnemonic: "lock_cmpxchg8b",
        kind: InlineAsmFixedInstructionKind::LockCmpxchg8b,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 1,
            operands: &[],
            implicit_clobbers: &[
                register!(InlineAsmFixedRegister::A),
                register!(InlineAsmFixedRegister::D),
                InlineAsmImplicitClobber::Flags,
            ],
        }],
        bare_clobbers: &[
            register!(InlineAsmFixedRegister::A),
            register!(InlineAsmFixedRegister::D),
            InlineAsmImplicitClobber::Flags,
        ],
    },
    InlineAsmFixedInstruction {
        mnemonic: "cmpxchg16b",
        kind: InlineAsmFixedInstructionKind::Cmpxchg16b,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 1,
            operands: &[],
            implicit_clobbers: &[
                register!(InlineAsmFixedRegister::A),
                register!(InlineAsmFixedRegister::D),
                InlineAsmImplicitClobber::Flags,
            ],
        }],
        bare_clobbers: &[
            register!(InlineAsmFixedRegister::A),
            register!(InlineAsmFixedRegister::D),
            InlineAsmImplicitClobber::Flags,
        ],
    },
    InlineAsmFixedInstruction {
        mnemonic: "lock_cmpxchg16b",
        kind: InlineAsmFixedInstructionKind::LockCmpxchg16b,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 1,
            operands: &[],
            implicit_clobbers: &[
                register!(InlineAsmFixedRegister::A),
                register!(InlineAsmFixedRegister::D),
                InlineAsmImplicitClobber::Flags,
            ],
        }],
        bare_clobbers: &[
            register!(InlineAsmFixedRegister::A),
            register!(InlineAsmFixedRegister::D),
            InlineAsmImplicitClobber::Flags,
        ],
    },
    InlineAsmFixedInstruction {
        mnemonic: "in",
        kind: InlineAsmFixedInstructionKind::In,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 2,
            operands: &[
                operand!(0, InlineAsmFixedRegister::A, InlineAsmOperandRole::Def),
                operand!(
                    1,
                    InlineAsmFixedRegister::D,
                    InlineAsmOperandRole::Use,
                    register
                ),
            ],
            implicit_clobbers: &[],
        }],
        bare_clobbers: &[register!(InlineAsmFixedRegister::A)],
    },
    InlineAsmFixedInstruction {
        mnemonic: "out",
        kind: InlineAsmFixedInstructionKind::Out,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 2,
            operands: &[
                operand!(
                    0,
                    InlineAsmFixedRegister::D,
                    InlineAsmOperandRole::Use,
                    register
                ),
                operand!(1, InlineAsmFixedRegister::A, InlineAsmOperandRole::Use),
            ],
            implicit_clobbers: &[],
        }],
        bare_clobbers: &[],
    },
    InlineAsmFixedInstruction {
        mnemonic: "rep_movs",
        kind: InlineAsmFixedInstructionKind::RepMovs,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 3,
            operands: &[
                operand!(0, InlineAsmFixedRegister::Di, InlineAsmOperandRole::UseDef),
                operand!(1, InlineAsmFixedRegister::Si, InlineAsmOperandRole::UseDef),
                operand!(2, InlineAsmFixedRegister::C, InlineAsmOperandRole::UseDef),
            ],
            implicit_clobbers: &[],
        }],
        bare_clobbers: &[
            register!(InlineAsmFixedRegister::Di),
            register!(InlineAsmFixedRegister::Si),
            register!(InlineAsmFixedRegister::C),
        ],
    },
    InlineAsmFixedInstruction {
        mnemonic: "rep_stos",
        kind: InlineAsmFixedInstructionKind::RepStos,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 3,
            operands: &[
                operand!(0, InlineAsmFixedRegister::Di, InlineAsmOperandRole::UseDef),
                operand!(1, InlineAsmFixedRegister::A, InlineAsmOperandRole::Use),
                operand!(2, InlineAsmFixedRegister::C, InlineAsmOperandRole::UseDef),
            ],
            implicit_clobbers: &[],
        }],
        bare_clobbers: &[
            register!(InlineAsmFixedRegister::Di),
            register!(InlineAsmFixedRegister::C),
        ],
    },
    InlineAsmFixedInstruction {
        mnemonic: "repe_cmps",
        kind: InlineAsmFixedInstructionKind::RepeCmps,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 3,
            operands: &[
                operand!(0, InlineAsmFixedRegister::Di, InlineAsmOperandRole::UseDef),
                operand!(1, InlineAsmFixedRegister::Si, InlineAsmOperandRole::UseDef),
                operand!(2, InlineAsmFixedRegister::C, InlineAsmOperandRole::UseDef),
            ],
            implicit_clobbers: &[InlineAsmImplicitClobber::Flags],
        }],
        bare_clobbers: &[
            register!(InlineAsmFixedRegister::Di),
            register!(InlineAsmFixedRegister::Si),
            register!(InlineAsmFixedRegister::C),
            InlineAsmImplicitClobber::Flags,
        ],
    },
    InlineAsmFixedInstruction {
        mnemonic: "repne_cmps",
        kind: InlineAsmFixedInstructionKind::RepneCmps,
        forms: &[InlineAsmFixedOperandForm {
            operand_count: 3,
            operands: &[
                operand!(0, InlineAsmFixedRegister::Di, InlineAsmOperandRole::UseDef),
                operand!(1, InlineAsmFixedRegister::Si, InlineAsmOperandRole::UseDef),
                operand!(2, InlineAsmFixedRegister::C, InlineAsmOperandRole::UseDef),
            ],
            implicit_clobbers: &[InlineAsmImplicitClobber::Flags],
        }],
        bare_clobbers: &[
            register!(InlineAsmFixedRegister::Di),
            register!(InlineAsmFixedRegister::Si),
            register!(InlineAsmFixedRegister::C),
            InlineAsmImplicitClobber::Flags,
        ],
    },
];

#[test]
fn fixed_instruction_table_matches_the_expected_abi_snapshot() {
    assert_eq!(
        INLINE_ASM_FIXED_INSTRUCTIONS, FIXED_INSTRUCTION_SNAPSHOT,
        "fixed-register roles or clobbers changed without updating the snapshot"
    );
    for instruction in INLINE_ASM_FIXED_INSTRUCTIONS {
        assert_eq!(
            inline_asm_fixed_instruction(instruction.mnemonic),
            Some(instruction),
            "{} must be mapped by the one parse-boundary table",
            instruction.mnemonic
        );
        if let Some(form) = instruction.form(0) {
            assert!(
                form.implicit_clobbers.is_empty(),
                "{} keeps operand-free effects in `bare_clobbers`",
                instruction.mnemonic
            );
            assert_eq!(
                instruction.implicit_clobbers(0),
                instruction.bare_clobbers,
                "{} exposes its bare effects through the shared accessor",
                instruction.mnemonic
            );
        }
    }
    assert_eq!(
        inline_asm_fixed_instruction("mul?SIZE"),
        inline_asm_fixed_instruction("mul")
    );
    assert_eq!(
        inline_asm_fixed_instruction("REP_MOVS.q"),
        inline_asm_fixed_instruction("rep_movs")
    );
}

#[test]
fn extended_gpr_spellings_resolve_to_the_same_physical_register() {
    use InlineAsmRegisterClass::{Gpr, Vec};

    use crate::{
        Register, inline_asm_auto_pin_for_local_name, inline_asm_fixed_register_for_class,
        parse_inline_asm_fixed_register,
    };

    for (number, register) in [
        (8, Register::R8),
        (9, Register::R9),
        (10, Register::R10),
        (11, Register::R11),
        (12, Register::R12),
        (13, Register::R13),
        (14, Register::R14),
        (15, Register::R15),
    ] {
        let canonical = format!("r{number}");
        let fixed = parse_inline_asm_fixed_register(&canonical).unwrap();
        assert_eq!(Register::from(fixed), register);
        assert_eq!(fixed.to_string(), canonical);
        assert_eq!(
            parse_inline_asm_fixed_register(&format!("_{number}")),
            Ok(fixed)
        );

        let bare = number.to_string();
        let vector = InlineAsmFixedRegister::Vec(number);
        assert_eq!(parse_inline_asm_fixed_register(&bare), Ok(vector));
        assert_eq!(inline_asm_fixed_register_for_class(vector, Vec), vector);
        assert_eq!(inline_asm_fixed_register_for_class(vector, Gpr), fixed);
        assert_eq!(inline_asm_auto_pin_for_local_name(&bare, Gpr), Some(fixed));
        assert_eq!(inline_asm_auto_pin_for_local_name(&bare, Vec), Some(vector));
    }
}

#[test]
fn out_of_range_numbers_do_not_name_extended_gprs() {
    use InlineAsmRegisterClass::Gpr;

    use crate::{
        Register, inline_asm_auto_pin_for_local_name, inline_asm_fixed_register_for_class,
        parse_inline_asm_fixed_register,
    };

    for spelling in ["r7", "_7", "r16", "_16"] {
        let error = parse_inline_asm_fixed_register(spelling).unwrap_err();
        assert_eq!(error.spelling, spelling);
    }
    let vector = parse_inline_asm_fixed_register("7").unwrap();
    assert_eq!(Register::from(vector), Register::Xmm(7));
    assert_eq!(inline_asm_fixed_register_for_class(vector, Gpr), vector);
    assert_eq!(inline_asm_auto_pin_for_local_name("7", Gpr), None);
}
