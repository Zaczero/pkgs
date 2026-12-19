//! Physical x86-64 registers and the register classes they can hold.

use crate::{ExtendedGpr, InlineAsmPhysicalRegister as IcedRegister};

macro_rules! gprs {
    ($($bank:ident, $byte:ident, $word:ident, $dword:ident, $qword:ident;)+) => {
        /// Physical registers exposed by the x86-64 assembler.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub enum Register {
            $($bank,)+
            Xmm(u8),
        }

        impl Register {
            pub const GPRS: [Self; 16] = [$(Self::$bank),+];

            pub(crate) fn physical_gpr<const BYTES: u8>(self) -> Option<IcedRegister> {
                const { assert!(matches!(BYTES, 1 | 2 | 4 | 8)) };
                Some(match self {
                    $(Self::$bank => match BYTES {
                        1 => IcedRegister::$byte,
                        2 => IcedRegister::$word,
                        4 => IcedRegister::$dword,
                        8 => IcedRegister::$qword,
                        _ => unreachable!(),
                    },)+
                    Self::Xmm(_) => return None,
                })
            }

            /// Map a physical iced register to its allocation bank. GPR subregisters
            /// and XMM/YMM aliases all name the same full register here.
            pub fn from_physical(register: IcedRegister) -> Option<Self> {
                let full = register.full_register();
                Some(match full {
                    $(IcedRegister::$qword => Self::$bank,)+
                    _ if matches!(register.size(), 16 | 32) && full.number() < 16 => {
                        Self::Xmm(full.number() as u8)
                    }
                    _ => return None,
                })
            }
        }
    };
}

// Allocation order, with the low byte, word, dword, and qword views of each GPR.
gprs! {
    Rax, AL, AX, EAX, RAX;
    Rcx, CL, CX, ECX, RCX;
    Rdx, DL, DX, EDX, RDX;
    Rbx, BL, BX, EBX, RBX;
    Rsp, SPL, SP, ESP, RSP;
    Rbp, BPL, BP, EBP, RBP;
    Rsi, SIL, SI, ESI, RSI;
    Rdi, DIL, DI, EDI, RDI;
    R8, R8L, R8W, R8D, R8;
    R9, R9L, R9W, R9D, R9;
    R10, R10L, R10W, R10D, R10;
    R11, R11L, R11W, R11D, R11;
    R12, R12L, R12W, R12D, R12;
    R13, R13L, R13W, R13D, R13;
    R14, R14L, R14W, R14D, R14;
    R15, R15L, R15W, R15D, R15;
}

impl Register {
    pub fn class(self) -> RegisterClass {
        match self {
            Self::Xmm(_) => RegisterClass::Xmm128,
            _ => RegisterClass::Gpr64,
        }
    }
}

impl From<crate::InlineAsmFixedRegister> for Register {
    fn from(register: crate::InlineAsmFixedRegister) -> Self {
        match register {
            crate::InlineAsmFixedRegister::A => Self::Rax,
            crate::InlineAsmFixedRegister::B => Self::Rbx,
            crate::InlineAsmFixedRegister::C => Self::Rcx,
            crate::InlineAsmFixedRegister::D => Self::Rdx,
            crate::InlineAsmFixedRegister::Bp => Self::Rbp,
            crate::InlineAsmFixedRegister::Si => Self::Rsi,
            crate::InlineAsmFixedRegister::Di => Self::Rdi,
            crate::InlineAsmFixedRegister::Sp => Self::Rsp,
            crate::InlineAsmFixedRegister::Gpr(register) => match register {
                ExtendedGpr::R8 => Self::R8,
                ExtendedGpr::R9 => Self::R9,
                ExtendedGpr::R10 => Self::R10,
                ExtendedGpr::R11 => Self::R11,
                ExtendedGpr::R12 => Self::R12,
                ExtendedGpr::R13 => Self::R13,
                ExtendedGpr::R14 => Self::R14,
                ExtendedGpr::R15 => Self::R15,
            },
            crate::InlineAsmFixedRegister::Vec(index) => Self::Xmm(index),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RegisterClass {
    Gpr64,
    Gpr32,
    Gpr16,
    Gpr8,
    Xmm128,
    Flags,
}

pub fn register_supports_class(register: Register, class: RegisterClass) -> bool {
    if matches!(register, Register::Xmm(_)) {
        class == RegisterClass::Xmm128
    } else {
        matches!(
            class,
            RegisterClass::Gpr64
                | RegisterClass::Gpr32
                | RegisterClass::Gpr16
                | RegisterClass::Gpr8
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exposes_register_classes() {
        assert_eq!(Register::Xmm(3).class(), RegisterClass::Xmm128);
        assert!(register_supports_class(Register::Rax, RegisterClass::Gpr8));
        assert!(register_supports_class(
            Register::Xmm(3),
            RegisterClass::Xmm128
        ));
    }
}
