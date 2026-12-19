//! Mapping of machine registers onto iced-x86 registers at each operand width.

use super::*;

pub fn iced_xmm(register: Register) -> Result<IcedRegister, EncodingError> {
    let Register::Xmm(index) = register else {
        return Err(EncodingError::UnsupportedRegister(register));
    };
    [
        IcedRegister::XMM0,
        IcedRegister::XMM1,
        IcedRegister::XMM2,
        IcedRegister::XMM3,
        IcedRegister::XMM4,
        IcedRegister::XMM5,
        IcedRegister::XMM6,
        IcedRegister::XMM7,
        IcedRegister::XMM8,
        IcedRegister::XMM9,
        IcedRegister::XMM10,
        IcedRegister::XMM11,
        IcedRegister::XMM12,
        IcedRegister::XMM13,
        IcedRegister::XMM14,
        IcedRegister::XMM15,
    ]
    .get(usize::from(index))
    .copied()
    .ok_or(EncodingError::UnsupportedRegister(register))
}

fn iced_gpr<const BYTES: u8>(register: Register) -> Result<IcedRegister, EncodingError> {
    register
        .physical_gpr::<BYTES>()
        .ok_or(EncodingError::UnsupportedRegister(register))
}

pub fn iced_register(register: Register) -> Result<IcedRegister, EncodingError> {
    match register {
        Register::Xmm(_) => iced_xmm(register),
        _ => iced_gpr::<8>(register),
    }
}

pub fn iced_vector_register(register: Register, ymm: bool) -> Result<IcedRegister, EncodingError> {
    if !ymm {
        return iced_register(register);
    }
    let Register::Xmm(index) = register else {
        return Err(EncodingError::UnsupportedRegister(register));
    };
    [
        IcedRegister::YMM0,
        IcedRegister::YMM1,
        IcedRegister::YMM2,
        IcedRegister::YMM3,
        IcedRegister::YMM4,
        IcedRegister::YMM5,
        IcedRegister::YMM6,
        IcedRegister::YMM7,
        IcedRegister::YMM8,
        IcedRegister::YMM9,
        IcedRegister::YMM10,
        IcedRegister::YMM11,
        IcedRegister::YMM12,
        IcedRegister::YMM13,
        IcedRegister::YMM14,
        IcedRegister::YMM15,
    ]
    .get(usize::from(index))
    .copied()
    .ok_or(EncodingError::UnsupportedRegister(register))
}

pub fn iced_byte_register(register: Register) -> Result<IcedRegister, EncodingError> {
    iced_gpr::<1>(register)
}

pub fn iced_word_register(register: Register) -> Result<IcedRegister, EncodingError> {
    iced_gpr::<2>(register)
}

pub fn iced_dword_register(register: Register) -> Result<IcedRegister, EncodingError> {
    iced_gpr::<4>(register)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gpr_views_preserve_allocation_order_and_round_trip() {
        use Register::*;

        assert_eq!(Register::GPRS, [
            Rax, Rcx, Rdx, Rbx, Rsp, Rbp, Rsi, Rdi, R8, R9, R10, R11, R12, R13, R14, R15
        ]);
        for (index, register) in Register::GPRS.into_iter().enumerate() {
            let full = iced_register(register).unwrap();
            assert!(full.is_gpr64());
            assert_eq!(full.number(), index);
            let byte = iced_byte_register(register).unwrap();
            assert!(!matches!(
                byte,
                IcedRegister::AH | IcedRegister::CH | IcedRegister::DH | IcedRegister::BH
            ));
            for (bytes, view) in [
                (1, byte),
                (2, iced_word_register(register).unwrap()),
                (4, iced_dword_register(register).unwrap()),
                (8, full),
            ] {
                assert_eq!(view.size(), bytes);
                assert_eq!(view.full_register(), full);
                assert_eq!(Register::from_physical(view), Some(register));
            }
        }
        for (view, register) in [
            (IcedRegister::AH, Rax),
            (IcedRegister::CH, Rcx),
            (IcedRegister::DH, Rdx),
            (IcedRegister::BH, Rbx),
        ] {
            assert_eq!(Register::from_physical(view), Some(register));
        }
    }

    #[test]
    fn vector_views_keep_their_width_and_reject_unsupported_registers() {
        for index in 0..16 {
            let register = Register::Xmm(index);
            let xmm = iced_xmm(register).unwrap();
            let ymm = iced_vector_register(register, true).unwrap();
            assert!(xmm.is_xmm());
            assert!(ymm.is_ymm());
            assert_eq!(xmm.number(), usize::from(index));
            assert_eq!(ymm.number(), usize::from(index));
            assert_eq!(iced_register(register), Ok(xmm));
            assert_eq!(iced_vector_register(register, false), Ok(xmm));
            assert_eq!(Register::from_physical(xmm), Some(register));
            assert_eq!(Register::from_physical(ymm), Some(register));
            let unsupported = Err(EncodingError::UnsupportedRegister(register));
            assert_eq!(iced_byte_register(register), unsupported);
            assert_eq!(iced_word_register(register), unsupported);
            assert_eq!(iced_dword_register(register), unsupported);
        }
        for register in [Register::Xmm(16), Register::Xmm(u8::MAX)] {
            let unsupported = Err(EncodingError::UnsupportedRegister(register));
            assert_eq!(iced_xmm(register), unsupported);
            assert_eq!(iced_register(register), unsupported);
            assert_eq!(iced_vector_register(register, false), unsupported);
            assert_eq!(iced_vector_register(register, true), unsupported);
        }
        let gpr = Register::Rax;
        assert_eq!(iced_xmm(gpr), Err(EncodingError::UnsupportedRegister(gpr)));
        assert_eq!(
            iced_vector_register(gpr, true),
            Err(EncodingError::UnsupportedRegister(gpr))
        );
        assert_eq!(iced_vector_register(gpr, false), Ok(IcedRegister::RAX));
        for unsupported in [
            IcedRegister::None,
            IcedRegister::RIP,
            IcedRegister::XMM16,
            IcedRegister::YMM16,
            IcedRegister::ZMM0,
        ] {
            assert_eq!(Register::from_physical(unsupported), None);
        }
    }
}
