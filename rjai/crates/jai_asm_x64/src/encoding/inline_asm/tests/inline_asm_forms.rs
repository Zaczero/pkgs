//! Encoded byte forms of individual inline-assembly mnemonics.

use super::*;

#[test]
fn encodes_width_aware_scalar_inline_assembly_forms() {
    let bindings = [
        ("a", Register::Rax),
        ("b", Register::Rbx),
        ("c", Register::Rcx),
        ("d", Register::Rdx),
    ];
    for (mnemonic, operands) in [
        ("mov.b", "a, 255"),
        ("mov.w", "a, b"),
        ("mov.d", "[a], b"),
        ("mov.q", "a, [b]"),
        ("add.b", "a, b"),
        ("sub.w", "a, b"),
        ("and.d", "a, b"),
        ("or.w", "a, b"),
        ("xor.q", "a, b"),
        ("cmp.b", "a, b"),
        ("mov.32", "a, b"),
        ("bsf.16", "a, b"),
        ("popcnt.16", "a, b"),
        ("not.8", "a"),
        ("not.32", "[a]"),
        ("imul.16", "a, b"),
        ("imul.32", "a, [b]"),
        ("imul.64", "a, b, 7"),
        ("mul.q", "a, b"),
        ("mul.q", "d, a, b"),
        ("idiv.32", "d, a, b"),
        ("div.64", "a, b"),
        ("adc", "a, 0"),
        ("sbb.q", "a, b"),
        ("test.d", "a, b"),
        ("test", "[a], 255"),
        ("inc", "a"),
        ("dec.32", "[a]"),
        ("neg.q", "b"),
        ("cbw", "a"),
        ("cwde", "a"),
        ("cdqe", "a"),
        ("cwd", "d, a"),
        ("cdq", "d, a"),
        ("cqo", "d, a"),
        ("movsxbd", "a, b"),
        ("movsxbq", "a, [b]"),
        ("movsxbw", "a, b"),
        ("movsxd", "a, b"),
        ("movsxwd", "a, [b]"),
        ("movsxwq", "a, b"),
        ("movzxbd", "a, b"),
        ("movzxbq", "a, [b]"),
        ("movzxbw", "a, b"),
        ("movzxwd", "a, [b]"),
        ("movzxwq", "a, b"),
        ("shl.d", "a, 16"),
        ("shr.w", "a, cl"),
        ("sar.q", "a"),
        ("tzcnt.w", "a, b"),
        ("lzcnt.d", "a, [b]"),
        ("bsf.q", "a, b"),
        ("bsr.w", "a, b"),
        ("bsr.d", "a, [b]"),
        ("popcnt.w", "a, b"),
        ("lea.q", "rax, [rdx]"),
        ("lea.q", "rax, [rdx + rax*4 + 16]"),
        ("lea.d", "a, [b + c*2 - 8]"),
        ("xadd.b", "[a], b"),
        ("xadd.w", "[a], b"),
        ("xadd.d", "[a], b"),
        ("xadd.q", "[a], b"),
        ("lock_xadd.b", "[a], b"),
        ("lock_xadd.w", "[a], b"),
        ("lock_xadd.d", "[a], b"),
        ("lock_xadd.q", "[a], b"),
        ("xchg.b", "a, [b]"),
        ("xchg.w", "a, [b]"),
        ("xchg.d", "a, [b]"),
        ("xchg.q", "a, [b]"),
        ("lock_xchg.b", "a, [b]"),
        ("lock_xchg.w", "a, [b]"),
        ("lock_xchg.d", "a, [b]"),
        ("lock_xchg.q", "a, [b]"),
        ("rep_movs.b", "di, si, c"),
        ("rep_movs.q", "di, si, c"),
        ("rep_stos.b", "di, a, c"),
        ("repe_cmps.b", "di, si, c"),
        ("repne_cmps.b", "di, si, c"),
        ("out.b", "0x21, a"),
        ("out.w", "d, a"),
        ("out.8", "0x21, a"),
        ("in.b", "a, d"),
        ("in.w", "a, 0x71"),
        ("crc32.b", "a, b"),
        ("crc32.w", "a, [b]"),
        ("crc32.d", "a, b"),
        ("crc32.q", "a, [b]"),
        ("movbe.w", "a, [b]"),
        ("movbe.d", "[a], b"),
        ("movbe.q", "c, [d]"),
    ] {
        let bytes = encode_inline_asm_statement(mnemonic, operands, &bindings)
            .unwrap_or_else(|error| panic!("{mnemonic} {operands}: {error:?}"));
        assert!(!bytes.is_empty(), "{mnemonic} {operands}");
    }
    for (mnemonic, operand) in [("bswap.w", "a"), ("bswap.d", "b"), ("bswap.q", "c")] {
        let bytes = encode_inline_asm_statement(mnemonic, operand, &bindings).unwrap();
        assert!(!bytes.is_empty(), "{mnemonic} {operand}");
    }
    assert_eq!(
        encode_inline_asm_statement("bswap.w", "a", &bindings).unwrap(),
        [0x66, 0xC1, 0xC8, 0x08]
    );
    for mnemonic in ["clc", "stc", "cmc", "lahf", "sahf", "cld", "std"] {
        let bytes = encode_inline_asm_statement(mnemonic, "", &[]).unwrap();
        assert!(!bytes.is_empty(), "{mnemonic}");
    }
}

#[test]
fn encodes_scalar_integer_immediates_at_the_selected_width() {
    for (mnemonic, operands, expected) in [
        ("mov.b", "al, -0_B1000_0000", &[0xB0, 0x80][..]),
        ("mov.b", "al, 0o377", &[0xB0, 0xFF][..]),
        (
            "mov.q",
            "rax, -9223372036854775808",
            &[0x48, 0xB8, 0, 0, 0, 0, 0, 0, 0, 0x80][..],
        ),
        ("mov.b", "al, 255", &[0xB0, 0xFF][..]),
        ("mov.w", "ax, 65535", &[0x66, 0xB8, 0xFF, 0xFF][..]),
        (
            "mov.d",
            "eax, 4294967295",
            &[0xB8, 0xFF, 0xFF, 0xFF, 0xFF][..],
        ),
        (
            "mov.q",
            "rax, 18446744073709551615",
            &[0x48, 0xB8, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF][..],
        ),
    ] {
        assert_eq!(
            encode_inline_asm_statement(mnemonic, operands, &[]).unwrap(),
            expected,
            "{mnemonic} {operands}"
        );
    }
}

#[test]
fn encodes_scalar_float_immediates_at_the_selected_ieee_width() {
    for (mnemonic, operands, expected) in [
        (
            "mov.d",
            "eax, 1.000000059604644775390626",
            &[0xB8, 0x01, 0x00, 0x80, 0x3F][..],
        ),
        (
            "mov.d",
            "eax, -0h7fa0_1234",
            &[0xB8, 0x34, 0x12, 0xA0, 0xFF][..],
        ),
        ("mov.d", "eax, -0.0", &[0xB8, 0, 0, 0, 0x80][..]),
        ("mov.d", "eax, 0h3c00", &[0xB8, 0x00, 0x3C, 0x00, 0x00][..]),
        (
            "mov.d",
            "eax, 0h3f800000",
            &[0xB8, 0x00, 0x00, 0x80, 0x3F][..],
        ),
        (
            "mov.d",
            "eax, 0h3ff0000000000000",
            &[0xB8, 0x00, 0x00, 0x80, 0x3F][..],
        ),
        (
            "mov.q",
            "rax, 0h3ff0000000000000",
            &[0x48, 0xB8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xF0, 0x3F][..],
        ),
        (
            "mov.d",
            "eax, 0x1.8p+1",
            &[0xB8, 0x00, 0x00, 0x40, 0x40][..],
        ),
        (
            "mov.q",
            "rax, 0x1.8p+1",
            &[0x48, 0xB8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x08, 0x40][..],
        ),
    ] {
        assert_eq!(
            encode_inline_asm_statement(mnemonic, operands, &[]).unwrap(),
            expected,
            "{mnemonic} {operands}"
        );
    }
}

#[test]
fn rejects_integer_outside_the_qword_range_instead_of_reinterpreting_it_as_float() {
    let error = encode_inline_asm_statement("mov.q", "rax, 18446744073709551616", &[]).unwrap_err();
    let EncodingError::InvalidImmediate {
        operand_index,
        message,
    } = error
    else {
        panic!("mov.q rax, 18446744073709551616: {error:?}");
    };
    assert_eq!(operand_index, 1);
    assert!(
        message.contains("integer immediate is outside the MOV encoder's 64-bit range"),
        "{message}"
    );
}

#[test]
fn malformed_move_immediates_report_the_source_operand() {
    for (mnemonic, operands, diagnostic) in [
        ("mov.q", "rax, -9223372036854775809", "64-bit range"),
        ("mov.d", "eax, 18446744073709551615", "does not fit"),
        ("mov.d", "eax, 0h12345", "exactly 4, 8, or 16 digits"),
        ("mov.d", "eax, 1e_2", "immediately by a digit or sign"),
        ("mov.d", "eax, 1.0 + 1", "expected one constant literal"),
    ] {
        let error = encode_inline_asm_statement(mnemonic, operands, &[]).unwrap_err();
        assert!(
            matches!(&error, EncodingError::InvalidImmediate { operand_index: 1, message } if message.contains(diagnostic)),
            "{mnemonic} {operands}: {error:?}"
        );
    }
}

#[test]
fn rejects_float_move_immediate_without_a_float_encoding_width() {
    let error = encode_inline_asm_statement("mov.w", "ax, 1.5", &[]).unwrap_err();
    let EncodingError::InvalidImmediate {
        operand_index,
        message,
    } = error
    else {
        panic!("mov.w ax, 1.5: {error:?}");
    };
    assert_eq!(operand_index, 1);
    assert!(
        message.contains("floating-point immediates require a 32- or 64-bit MOV form"),
        "{message}"
    );
}

#[test]
fn encodes_explicit_atomic_exchange_forms_with_lock_prefixes() {
    let bindings = [("a", Register::Rax), ("b", Register::Rbx)];
    for (mnemonic, operands) in [
        ("xadd.q", "[a], b"),
        ("lock_xadd.q", "[a], b"),
        ("xchg.q", "a, [b]"),
        ("lock_xchg.q", "a, [b]"),
        ("lock_or.8", "[a], b"),
        ("lock_and.8", "[a], b"),
        ("lock_add.q", "[a], b"),
        ("lock_sub.d", "[a], 1"),
        ("lock_adc.w", "[a], b"),
        ("lock_sbb.b", "[a], 1"),
        ("lock_xor.q", "[a], b"),
        ("lock_inc.q", "[a]"),
        ("lock_dec.d", "[a]"),
        ("lock_neg.w", "[a]"),
        ("lock_not.b", "[a]"),
        ("cmpxchg8b", "[a]"),
        ("lock_cmpxchg8b", "[a]"),
        ("cmpxchg16b", "[a]"),
        ("lock_cmpxchg16b", "[a]"),
    ] {
        let bytes = encode_inline_asm_statement(mnemonic, operands, &bindings).unwrap();
        assert!(!bytes.is_empty(), "{mnemonic} {operands}");
        assert_eq!(
            bytes[0] == 0xF0,
            mnemonic.starts_with("lock_"),
            "{mnemonic} {operands}: {bytes:02x?}"
        );
    }
}

#[test]
fn xadd_encodes_memory_as_the_destination_for_every_scalar_width() {
    let bindings = [("address", Register::Rax), ("addend", Register::Rbx)];
    for (width, expected) in [
        ("b", vec![0x0F, 0xC0, 0x18]),
        ("w", vec![0x66, 0x0F, 0xC1, 0x18]),
        ("d", vec![0x0F, 0xC1, 0x18]),
        ("q", vec![0x48, 0x0F, 0xC1, 0x18]),
    ] {
        let bytes =
            encode_inline_asm_statement(&format!("xadd.{width}"), "[address], addend", &bindings)
                .unwrap();
        assert_eq!(
            bytes, expected,
            "xadd.{width} must encode rm, r; memory is the accumulating destination"
        );
    }
}

#[test]
fn encodes_carry_chain_addition_forms() {
    let bindings = [("a", Register::Rax), ("b", Register::Rbx)];
    for mnemonic in ["adcx.d", "adcx.q", "adox.d", "adox.q"] {
        let bytes = encode_inline_asm_statement(mnemonic, "a, b", &bindings).unwrap();
        assert!(!bytes.is_empty(), "{mnemonic}");
    }
}

#[test]
fn encodes_scalar_rotate_and_double_shift_forms() {
    let bindings = [
        ("a", Register::Rax),
        ("b", Register::Rbx),
        ("address", Register::Rcx),
    ];
    for (mnemonic, operands) in [
        ("rol.b", "a, 3"),
        ("ror.w", "a"),
        ("rol.d", "a, cl"),
        ("ror.q", "[address], 7"),
        ("rcl.b", "a, 2"),
        ("rcr.w", "a"),
        ("rcl.d", "a, cl"),
        ("rcr.q", "[address], 5"),
        ("shld.w", "a, b, 4"),
        ("shld.d", "[address], b, cl"),
        ("shrd.q", "a, b, 9"),
        ("shrd.w", "[address], b, cl"),
    ] {
        let bytes = encode_inline_asm_statement(mnemonic, operands, &bindings).unwrap();
        assert!(!bytes.is_empty(), "{mnemonic} {operands}");
    }
}

#[test]
fn encodes_compare_exchange_forms_with_implicit_accumulator() {
    let bindings = [("address", Register::Rbx), ("desired", Register::Rcx)];
    for width in ["b", "w", "d", "q"] {
        for mnemonic in ["cmpxchg", "lock_cmpxchg"] {
            let bytes = encode_inline_asm_statement(
                &format!("{mnemonic}.{width}"),
                "[address], desired",
                &bindings,
            )
            .unwrap();
            assert!(!bytes.is_empty(), "{mnemonic}.{width}");
            assert_eq!(
                bytes[0] == 0xF0,
                mnemonic.starts_with("lock_"),
                "{mnemonic}.{width}: {bytes:02x?}"
            );
        }
    }
}

#[test]
fn encodes_byte_shuffle_and_vector_mask_forms() {
    let vectors = [
        ("destination", Register::Xmm(0)),
        ("lhs", Register::Xmm(1)),
        ("rhs", Register::Xmm(2)),
        ("address", Register::Rax),
    ];
    for (mnemonic, operands) in [
        ("pshufb.x", "destination, lhs"),
        ("pshufb.x", "destination, [address]"),
        ("pshufb.y", "destination, lhs, rhs"),
        ("pmovmskb.x", "a, destination"),
        ("pmovmskb.y", "a, destination"),
        ("perm2i128", "destination, lhs, rhs, 1"),
    ] {
        let bytes = encode_inline_asm_statement(mnemonic, operands, &vectors).unwrap();
        assert!(!bytes.is_empty(), "{mnemonic} {operands}");
    }
}

#[test]
fn encodes_packed_integer_simd_family() {
    let bindings = [
        ("destination", Register::Xmm(0)),
        ("lhs", Register::Xmm(1)),
        ("rhs", Register::Xmm(2)),
        ("address", Register::Rax),
    ];
    for (mnemonic, operands) in [
        ("packsswb.x", "destination, lhs"),
        ("packsswb.y", "destination, lhs, rhs"),
        ("packssdw.x", "destination, [address]"),
        ("packssdw.y", "destination, lhs, [address]"),
        ("pmaddubsw.x", "destination, lhs"),
        ("pmaddubsw.y", "destination, lhs, rhs"),
        ("pmaddwd.x", "destination, [address]"),
        ("pmaddwd.y", "destination, lhs, [address]"),
        ("punpcklbw.x", "destination, lhs"),
        ("punpcklbw.y", "destination, lhs, rhs"),
        ("punpckhbw.x", "destination, [address]"),
        ("punpckhwd.y", "destination, lhs, [address]"),
        ("punpcklwd.x", "destination, lhs"),
        ("pcmpgtw.y", "destination, lhs, rhs"),
        ("pcmpeqd.x", "destination, [address]"),
        ("pmaxsw.y", "destination, lhs, rhs"),
        ("paddd.x", "destination, lhs"),
        ("paddd.y", "destination, lhs, [address]"),
        ("psraw.x", "destination, 6"),
        ("psraw.y", "destination, 6"),
        ("pslldq.x", "destination, 4"),
        ("pslldq.y", "destination, 4"),
    ] {
        let bytes = encode_inline_asm_statement(mnemonic, operands, &bindings).unwrap();
        assert!(!bytes.is_empty(), "{mnemonic} {operands}");
    }
}

#[test]
fn encodes_setcc_condition_forms() {
    let bindings = [("result", Register::Rax)];
    for mnemonic in [
        "seto", "setno", "setc", "setb", "setae", "sete", "setne", "setbe", "seta", "sets",
        "setns", "setp", "setnp", "setl", "setge", "setle", "setg",
    ] {
        let bytes = encode_inline_asm_statement(mnemonic, "result", &bindings).unwrap();
        assert_eq!(bytes.len(), 3, "{mnemonic}: {bytes:02x?}");
    }
}

#[test]
fn encodes_conditional_move_condition_forms() {
    for condition in [
        "cmovo", "cmovno", "cmovb", "cmovae", "cmove", "cmovne", "cmovbe", "cmova", "cmovs",
        "cmovns", "cmovp", "cmovnp", "cmovl", "cmovge", "cmovle", "cmovg",
    ] {
        for width in ["w", "d", "q"] {
            let mnemonic = format!("{condition}.{width}");
            assert!(
                !encode_inline_asm_statement(&mnemonic, "rax, rbx", &[])
                    .unwrap()
                    .is_empty(),
                "{mnemonic} registers"
            );
            assert!(
                !encode_inline_asm_statement(&mnemonic, "rax, [rcx]", &[])
                    .unwrap()
                    .is_empty(),
                "{mnemonic} memory"
            );
        }
    }
    for alias in [
        "cmovc", "cmovnae", "cmovnb", "cmovnc", "cmovz", "cmovnz", "cmovna", "cmovnbe", "cmovpe",
        "cmovpo", "cmovnge", "cmovnl", "cmovng", "cmovnle",
    ] {
        assert!(
            !encode_inline_asm_statement(&format!("{alias}.q"), "rax, rbx", &[])
                .unwrap()
                .is_empty(),
            "{alias}"
        );
    }
}

#[test]
fn encodes_bit_test_family_forms() {
    let bindings = [
        ("value", Register::Rax),
        ("index", Register::Rcx),
        ("address", Register::Rdx),
    ];
    for (mnemonic, operands) in [
        ("bt.w", "value, index"),
        ("bt.d", "[address], 5"),
        ("bt.q", "value, 7"),
        ("bts.d", "value, index"),
        ("btr.q", "value, index"),
        ("btc.w", "[address], 1"),
        ("lock_bts.d", "[address], index"),
        ("lock_btr.d", "[address], index"),
        ("lock_btc.q", "[address], 2"),
    ] {
        let bytes = encode_inline_asm_statement(mnemonic, operands, &bindings).unwrap();
        assert!(!bytes.is_empty(), "{mnemonic} {operands}");
        if mnemonic.starts_with("lock_") {
            assert_eq!(bytes[0], 0xF0, "{mnemonic}: {bytes:02x?}");
        }
    }
}

#[test]
fn encodes_packed_float_arithmetic_round_convert_and_blend_forms() {
    let bindings = [
        ("destination", Register::Xmm(0)),
        ("lhs", Register::Xmm(1)),
        ("rhs", Register::Xmm(2)),
        ("mask", Register::Xmm(3)),
        ("address", Register::Rax),
    ];
    for (mnemonic, operands) in [
        ("addps.x", "destination, lhs"),
        ("subps.y", "destination, lhs, rhs"),
        ("mulps.y", "destination, lhs, [address]"),
        ("divps.x", "destination, [address]"),
        ("addpd.x", "destination, lhs"),
        ("subpd.y", "destination, lhs, rhs"),
        ("mulpd.y", "destination, lhs, [address]"),
        ("divpd.x", "destination, [address]"),
        ("sqrtps.x", "destination, lhs"),
        ("sqrtps.y", "destination, [address]"),
        ("sqrtpd.x", "destination, lhs"),
        ("sqrtpd.y", "destination, [address]"),
        ("minps.x", "destination, lhs"),
        ("maxps.y", "destination, lhs, rhs"),
        ("minpd.y", "destination, lhs, [address]"),
        ("maxpd.x", "destination, [address]"),
        ("movaps.x", "destination, [address]"),
        ("movaps.y", "destination, lhs"),
        ("cmpps.x", "destination, lhs, rhs, 0"),
        ("cmppd.y", "destination, lhs, [address], 14"),
        ("cmpss", "destination, lhs, 0"),
        ("cmpsd", "destination, [address], 7"),
        ("andps.y", "destination, lhs, rhs"),
        ("orps.y", "destination, lhs, [address]"),
        ("xorps.y", "destination, lhs, rhs"),
        ("fmadd231ps.y", "destination, lhs, rhs"),
        ("fnmadd231ps.y", "destination, lhs, [address]"),
        ("roundps.y", "destination, [address], 9"),
        ("cvtps2dq.y", "destination, lhs"),
        ("blendvps.y", "destination, lhs, rhs, mask"),
    ] {
        let bytes = encode_inline_asm_statement(mnemonic, operands, &bindings).unwrap();
        assert!(!bytes.is_empty(), "{mnemonic} {operands}");
    }
}

#[test]
fn encodes_scalar_sse_move_round_and_sqrt_forms() {
    let bindings = [
        ("destination", Register::Xmm(0)),
        ("source", Register::Xmm(1)),
        ("address", Register::Rax),
    ];
    for (mnemonic, operands) in [
        ("movss", "destination, [address]"),
        ("movss", "[address], destination"),
        ("movsd", "destination, source"),
        ("movsd", "[address], source"),
        ("roundss", "destination, [address], 2"),
        ("roundsd", "destination, source, 1"),
        ("sqrtss", "destination, [address]"),
        ("sqrtsd", "destination, source"),
    ] {
        let bytes = encode_inline_asm_statement(mnemonic, operands, &bindings).unwrap();
        assert!(!bytes.is_empty(), "{mnemonic} {operands}");
    }
}

#[test]
fn encodes_bmi1_bit_reset_forms() {
    let bindings = [
        ("destination", Register::Rax),
        ("source", Register::Rcx),
        ("address", Register::Rdx),
    ];
    for (mnemonic, operands) in [
        ("blsr.d", "destination, source"),
        ("blsr.q", "destination, [address]"),
    ] {
        let bytes = encode_inline_asm_statement(mnemonic, operands, &bindings).unwrap();
        assert!(!bytes.is_empty(), "{mnemonic} {operands}");
    }
}

#[test]
fn encodes_bmi2_parallel_bit_extract_forms() {
    let bindings = [
        ("destination", Register::Rax),
        ("source", Register::Rcx),
        ("mask", Register::Rdx),
        ("address", Register::Rsi),
    ];
    for (mnemonic, operands) in [
        ("pext.d", "destination, source, mask"),
        ("pext.q", "destination, source, [address]"),
    ] {
        let bytes = encode_inline_asm_statement(mnemonic, operands, &bindings).unwrap();
        assert!(!bytes.is_empty(), "{mnemonic} {operands}");
    }
}

#[test]
fn encodes_bmi1_bit_isolation_forms() {
    let bindings = [("destination", Register::Rax), ("source", Register::Rbx)];
    for mnemonic in [
        "blsi.d", "blsmsk.d", "blsr.d", "blsi.q", "blsmsk.q", "blsr.q",
    ] {
        let register =
            encode_inline_asm_statement(mnemonic, "destination, source", &bindings).unwrap();
        let memory =
            encode_inline_asm_statement(mnemonic, "destination, [source]", &bindings).unwrap();
        assert!(!register.is_empty(), "{mnemonic} register");
        assert!(!memory.is_empty(), "{mnemonic} memory");
    }
}

#[test]
fn encodes_bmi_ternary_bit_manipulation_forms() {
    let bindings = [
        ("destination", Register::Rax),
        ("first", Register::Rbx),
        ("second", Register::Rcx),
    ];
    for mnemonic in ["andn.d", "andn.q", "bextr.d", "bextr.q", "bzhi.d", "bzhi.q"] {
        let register =
            encode_inline_asm_statement(mnemonic, "destination, first, second", &bindings).unwrap();
        assert!(!register.is_empty(), "{mnemonic} register");
    }
    let memory =
        encode_inline_asm_statement("andn.d", "destination, first, [second]", &bindings).unwrap();
    assert!(!memory.is_empty(), "andn.d memory");
    for mnemonic in ["bextr.d", "bzhi.d"] {
        let memory =
            encode_inline_asm_statement(mnemonic, "destination, [first], second", &bindings)
                .unwrap();
        assert!(!memory.is_empty(), "{mnemonic} memory");
    }
}

#[test]
fn encodes_carryless_multiply_vector_forms() {
    let bindings = [
        ("destination", Register::Xmm(0)),
        ("lhs", Register::Xmm(1)),
        ("rhs", Register::Xmm(2)),
        ("address", Register::Rax),
    ];
    for mnemonic in ["pclmulqdq.x", "pclmulqdq.y", "vpclmulqdq.x", "vpclmulqdq.y"] {
        let bytes =
            encode_inline_asm_statement(mnemonic, "destination, lhs, rhs, 0", &bindings).unwrap();
        assert!(!bytes.is_empty(), "{mnemonic}");
    }
    let legacy =
        encode_inline_asm_statement("pclmulqdq.x", "destination, rhs, 0", &bindings).unwrap();
    assert!(!legacy.is_empty());
    let memory = encode_inline_asm_statement(
        "pclmulqdq.x",
        "destination, lhs, [address], 0x10",
        &bindings,
    )
    .unwrap();
    assert!(!memory.is_empty());
}

#[test]
fn encodes_runtime_entropy_instruction_forms() {
    let bindings = [("value", Register::Rax)];
    for mnemonic in [
        "rdrand.w", "rdrand.d", "rdrand.q", "rdseed.w", "rdseed.d", "rdseed.q",
    ] {
        let bytes = encode_inline_asm_statement(mnemonic, "value", &bindings).unwrap();
        assert!(!bytes.is_empty(), "{mnemonic}");
    }
}

#[test]
fn encodes_xgetbv_and_xsetbv_fixed_register_forms() {
    assert!(
        !encode_inline_asm_statement("xgetbv", "rax, rdx, rcx", &[])
            .unwrap()
            .is_empty()
    );
    assert!(
        !encode_inline_asm_statement("xsetbv", "rax, rdx, rcx", &[])
            .unwrap()
            .is_empty()
    );
    assert!(encode_inline_asm_statement("xgetbv", "rax, rdx, rbx", &[]).is_err());
}

#[test]
fn encodes_cpuid_fixed_register_form() {
    let bytes = encode_inline_asm_statement("cpuid", "eax, ebx, ecx, edx", &[]).unwrap();
    assert_eq!(bytes, [0x0F, 0xA2]);
}

#[test]
fn encodes_syscall_sysret_and_jai_extended_register_aliases() {
    assert_eq!(encode_inline_asm_statement("syscall", "", &[]).unwrap(), [
        0x0F, 0x05
    ]);
    assert_eq!(
        encode_inline_asm_statement("syscall", "c, _11, rax", &[]).unwrap(),
        [0x0F, 0x05]
    );
    assert_eq!(encode_inline_asm_statement("sysret", "", &[]).unwrap(), [
        0x48, 0x0F, 0x07
    ]);
    let bytes = encode_inline_asm_statement("mov.q", "_11, 1", &[]).unwrap();
    assert_eq!(bytes, [0x49, 0xBB, 1, 0, 0, 0, 0, 0, 0, 0]);
}

#[test]
fn encodes_every_former_operand_free_system_mnemonic() {
    for (mnemonic, expected) in [
        ("nop", &[0x90][..]),
        ("pause", &[0xF3, 0x90][..]),
        ("int3", &[0xCC][..]),
        ("lfence", &[0x0F, 0xAE, 0xE8][..]),
        ("sfence", &[0x0F, 0xAE, 0xF8][..]),
        ("mfence", &[0x0F, 0xAE, 0xF0][..]),
        ("cli", &[0xFA][..]),
        ("sti", &[0xFB][..]),
        ("hlt", &[0xF4][..]),
        ("clc", &[0xF8][..]),
        ("stc", &[0xF9][..]),
        ("cmc", &[0xF5][..]),
        ("lahf", &[0x9F][..]),
        ("sahf", &[0x9E][..]),
        ("cld", &[0xFC][..]),
        ("std", &[0xFD][..]),
        ("serialize", &[0x0F, 0x01, 0xE8][..]),
        ("sysret", &[0x48, 0x0F, 0x07][..]),
    ] {
        assert_eq!(
            encode_inline_asm_statement(mnemonic, "", &[]).unwrap(),
            expected,
            "{mnemonic}"
        );
    }
}

#[test]
fn keeps_the_unknown_operand_free_mnemonic_diagnostic() {
    let error = encode_inline_asm_statement("not_an_instruction", "", &[]).unwrap_err();
    let EncodingError::Encoder(message) = error else {
        panic!("unknown mnemonic must retain its encoder diagnostic: {error:?}");
    };
    assert!(message.contains("unsupported operand-free"), "{message}");
    assert!(message.contains("not_an_instruction"), "{message}");
}

#[test]
fn rejects_syscall_registers_outside_its_fixed_operand_order() {
    let error = encode_inline_asm_statement("syscall", "c, _11, rbx", &[]).unwrap_err();
    let EncodingError::Encoder(message) = error else {
        panic!("invalid syscall outputs must retain their encoder diagnostic: {error:?}");
    };
    assert!(
        message.contains("rax"),
        "the expected RAX output must be named: {message}"
    );
    let error = encode_inline_asm_statement("syscall", "c, rax", &[]).unwrap_err();
    let EncodingError::Encoder(message) = error else {
        panic!("missing syscall registers must retain their encoder diagnostic: {error:?}");
    };
    assert!(
        message.contains("rcx") && message.contains("r11") && message.contains("rax"),
        "the required fixed-register sequence must be named: {message}"
    );
}

#[test]
fn encodes_operand_free_serialize() {
    let bytes = encode_inline_asm_statement("serialize", "", &[]).unwrap();
    assert_eq!(bytes, [0x0F, 0x01, 0xE8]);
}

#[test]
fn encodes_memory_only_prefetch_forms() {
    for mnemonic in [
        "prefetchnta",
        "prefetcht0",
        "prefetcht1",
        "prefetcht2",
        "prefetchw",
    ] {
        let bytes = encode_inline_asm_statement(mnemonic, "[rax + 32]", &[]).unwrap();
        assert!(!bytes.is_empty(), "{mnemonic}");
    }
    let bindings = [("address", Register::R12)];
    assert!(
        !encode_inline_asm_statement("prefetcht0", "[address]", &bindings)
            .unwrap()
            .is_empty()
    );
    assert!(encode_inline_asm_statement("prefetcht0.q", "[rax]", &[]).is_err());
}

#[test]
fn encodes_fsgsbase_register_forms() {
    for (mnemonic, operand, expected) in [
        ("rdfsbase", "rax", &[0xF3, 0x48, 0x0F, 0xAE, 0xC0][..]),
        ("wrfsbase", "r12", &[0xF3, 0x49, 0x0F, 0xAE, 0xD4][..]),
        ("rdgsbase", "rax", &[0xF3, 0x48, 0x0F, 0xAE, 0xC8][..]),
        ("wrgsbase", "r12", &[0xF3, 0x49, 0x0F, 0xAE, 0xDC][..]),
    ] {
        assert_eq!(
            encode_inline_asm_statement(mnemonic, operand, &[]).unwrap(),
            expected,
            "{mnemonic} {operand}"
        );
    }
    let bindings = [("base", Register::R13)];
    assert!(
        !encode_inline_asm_statement("wrgsbase", "base", &bindings)
            .unwrap()
            .is_empty()
    );
    assert!(encode_inline_asm_statement("wrgsbase.q", "rax", &[]).is_err());
    assert!(encode_inline_asm_statement("wrgsbase", "[rax]", &[]).is_err());
}

#[test]
fn encodes_cr4_control_register_forms() {
    for (mnemonic, operand) in [("get_cr4", "rax"), ("set_cr4", "r12")] {
        let bytes = encode_inline_asm_statement(mnemonic, operand, &[]).unwrap();
        assert!(!bytes.is_empty(), "{mnemonic} {operand}");
    }
    let bindings = [("value", Register::R13)];
    assert!(
        !encode_inline_asm_statement("get_cr4", "value", &bindings)
            .unwrap()
            .is_empty()
    );
    assert!(encode_inline_asm_statement("get_cr4.q", "rax", &[]).is_err());
}

#[test]
fn encodes_kernel_system_control_forms() {
    for (mnemonic, operand) in [
        ("get_cr0", "rax"),
        ("set_cr0", "r12"),
        ("get_cr2", "rax"),
        ("get_cr3", "rax"),
        ("set_cr3", "r12"),
        ("get_cr4", "rax"),
        ("set_cr4", "r12"),
        ("get_dr6", "r13"),
    ] {
        let bytes = encode_inline_asm_statement(mnemonic, operand, &[]).unwrap();
        assert!(!bytes.is_empty(), "{mnemonic} {operand}");
    }
    for mnemonic in [
        "lgdt",
        "lidt",
        "invlpg",
        "ldmxcsr",
        "stmxcsr",
        "clflush",
        "clflushopt",
        "clwb",
    ] {
        let bytes = encode_inline_asm_statement(mnemonic, "[rax + 16]", &[]).unwrap();
        assert!(!bytes.is_empty(), "{mnemonic}");
    }
    for mnemonic in ["rdmsr", "wrmsr"] {
        let bytes = encode_inline_asm_statement(mnemonic, "rdx, rax, rcx", &[]).unwrap();
        assert!(!bytes.is_empty(), "{mnemonic}");
    }
    for (mnemonic, operands) in [
        ("rdtsc", "rax, rdx"),
        ("rdtscp", "rax, rdx, rcx"),
        ("rdpmc", "rax, rdx, rcx"),
    ] {
        let bytes = encode_inline_asm_statement(mnemonic, operands, &[]).unwrap();
        assert!(!bytes.is_empty(), "{mnemonic}");
    }
    assert!(encode_inline_asm_statement("lgdt.q", "[rax]", &[]).is_err());
    assert!(encode_inline_asm_statement("rdmsr", "eax, edx", &[]).is_err());
}

#[test]
fn encodes_aes_ni_forms() {
    let bindings = [
        ("destination", Register::Xmm(0)),
        ("source", Register::Xmm(1)),
        ("address", Register::Rax),
    ];
    for mnemonic in ["aesimc", "aesenc", "aesenclast", "aesdec", "aesdeclast"] {
        assert!(
            !encode_inline_asm_statement(mnemonic, "destination, source", &bindings)
                .unwrap()
                .is_empty(),
            "{mnemonic}"
        );
        assert!(
            !encode_inline_asm_statement(mnemonic, "destination, [address + 16]", &bindings)
                .unwrap()
                .is_empty(),
            "{mnemonic} memory"
        );
    }
    assert!(
        !encode_inline_asm_statement("aeskeygenassist", "destination, source, 0x1b", &bindings)
            .unwrap()
            .is_empty()
    );
    assert!(encode_inline_asm_statement("aesenc.q", "destination, source", &bindings).is_err());
    assert!(
        encode_inline_asm_statement("aeskeygenassist", "destination, source, 256", &bindings)
            .is_err()
    );
}

#[test]
fn encodes_sha_ni_xmm_forms() {
    let bindings = [
        ("destination", Register::Xmm(0)),
        ("source", Register::Xmm(1)),
    ];
    for mnemonic in [
        "sha1msg1",
        "sha1msg2",
        "sha1nexte",
        "sha256msg1",
        "sha256msg2",
        "sha256rnds2",
    ] {
        assert!(
            !encode_inline_asm_statement(mnemonic, "destination, source", &bindings)
                .unwrap()
                .is_empty(),
            "{mnemonic}"
        );
        assert!(
            !encode_inline_asm_statement(mnemonic, "destination, [rax]", &bindings)
                .unwrap()
                .is_empty(),
            "{mnemonic} memory"
        );
    }
    assert!(
        !encode_inline_asm_statement("sha1rnds4", "destination, source, 0", &bindings)
            .unwrap()
            .is_empty()
    );
    assert!(
        !encode_inline_asm_statement("sha1rnds4", "destination, [rax], 3", &bindings)
            .unwrap()
            .is_empty()
    );
    assert!(
        encode_inline_asm_statement("sha1rnds4", "destination, source, 256", &bindings).is_err()
    );
}

#[test]
fn scalar_to_xmm_and_byte_broadcast_widths() {
    let bindings = [("dst", Register::Xmm(0)), ("src", Register::Xmm(1))];
    for (name, args, expected) in [
        ("movq", "dst, rax", [0x66, 0x48, 0x0F, 0x6E, 0xC0]),
        ("pbroadcastb.x", "dst, src", [0xC4, 0xE2, 0x79, 0x78, 0xC1]),
        ("pbroadcastb.y", "dst, src", [0xC4, 0xE2, 0x7D, 0x78, 0xC1]),
    ] {
        assert_eq!(
            encode_inline_asm_statement(name, args, &bindings).unwrap(),
            expected
        );
    }
    for (name, args) in [
        ("movq.y", "dst, rax"),
        ("movq", "ymm0, rax"),
        ("movd.256", "dst, rax"),
        ("pbroadcastb.z", "dst, src"),
        ("pbroadcastb.y", "dst, ymm1"),
    ] {
        assert!(encode_inline_asm_statement(name, args, &bindings).is_err());
    }
}

#[test]
fn encodes_simd_lane_transfer_and_broadcast_forms() {
    let bindings = [
        ("destination", Register::Xmm(0)),
        ("lhs", Register::Xmm(1)),
        ("scalar", Register::Rax),
        ("address", Register::Rbx),
    ];
    for (mnemonic, operands) in [
        ("movd", "destination, scalar"),
        ("movd", "scalar, destination"),
        ("movq", "destination, scalar"),
        ("movq", "scalar, destination"),
        ("movq", "destination, [address]"),
        ("movq", "[address], destination"),
        ("pinsrb", "destination, scalar, 0"),
        ("pinsrb", "destination, [address], 0"),
        ("pshufd.x", "destination, lhs, 0x1b"),
        ("pshufd", "destination, lhs, 0"),
        ("pextrd", "scalar, destination, 1"),
        ("extracti128", "destination, lhs, 1"),
        ("broadcastss.y", "destination, [address]"),
        ("pbroadcastw.y", "destination, lhs"),
        ("pbroadcastw", "destination, lhs"),
        ("psraw.x", "destination, lhs, 6"),
        ("psraw.y", "destination, lhs, 6"),
        ("pslldq.x", "destination, lhs, 4"),
        ("pslldq.y", "destination, lhs, 4"),
    ] {
        let bytes = encode_inline_asm_statement(mnemonic, operands, &bindings).unwrap();
        assert!(!bytes.is_empty(), "{mnemonic} {operands}");
    }
}

#[test]
fn encodes_destructive_packed_integer_sse_and_ymm_forms() {
    for mnemonic in [
        "pand.x",
        "pandn.x",
        "pcmpeqb.x",
        "pcmpgtb.x",
        "paddw.x",
        "psubw.x",
        "por.x",
    ] {
        assert!(
            !encode_inline_asm_statement(mnemonic, "xmm0, xmm1", &[])
                .unwrap()
                .is_empty(),
            "{mnemonic}"
        );
        assert!(
            !encode_inline_asm_statement(mnemonic, "xmm0, [rax]", &[])
                .unwrap()
                .is_empty(),
            "{mnemonic} memory"
        );
    }
    for mnemonic in [
        "pand.y",
        "pandn.y",
        "pcmpeqb.y",
        "pcmpgtb.y",
        "paddw.y",
        "psubw.y",
        "por.y",
    ] {
        let register = encode_inline_asm_statement(mnemonic, "xmm0, xmm1", &[]).unwrap();
        assert!(
            register
                .first()
                .is_some_and(|byte| matches!(*byte, 0xC4 | 0xC5)),
            "{mnemonic}: {register:?}"
        );
        let memory = encode_inline_asm_statement(mnemonic, "xmm0, [rax]", &[]).unwrap();
        assert!(
            memory
                .first()
                .is_some_and(|byte| matches!(*byte, 0xC4 | 0xC5)),
            "{mnemonic} memory: {memory:?}"
        );
    }
    for mnemonic in ["pand.x", "pandn.x", "pand.y", "pandn.y"] {
        let register = encode_inline_asm_statement(mnemonic, "xmm0, xmm1, xmm2", &[]).unwrap();
        assert!(!register.is_empty(), "{mnemonic} three-register");
        let memory = encode_inline_asm_statement(mnemonic, "xmm0, xmm1, [rax]", &[]).unwrap();
        assert!(!memory.is_empty(), "{mnemonic} three-operand memory");
    }
}

#[test]
fn encodes_scalar_sse_arithmetic_forms() {
    let bindings = [
        ("destination", Register::Xmm(0)),
        ("source", Register::Xmm(1)),
    ];
    for mnemonic in [
        "addss", "subss", "mulss", "divss", "addsd", "subsd", "mulsd", "divsd",
    ] {
        assert!(
            !encode_inline_asm_statement(mnemonic, "destination, source", &bindings)
                .unwrap()
                .is_empty(),
            "{mnemonic}"
        );
        assert!(
            !encode_inline_asm_statement(mnemonic, "destination, [rax]", &bindings)
                .unwrap()
                .is_empty(),
            "{mnemonic} memory"
        );
    }
}

/// The single instruction `bytes` encode, in NASM syntax.
fn disassemble(bytes: &[u8]) -> String {
    use iced_x86::{Decoder, DecoderOptions, Formatter, NasmFormatter};
    let mut decoder = Decoder::new(64, bytes, DecoderOptions::NONE);
    let instruction = decoder.decode();
    assert!(
        !decoder.can_decode(),
        "more than one instruction in {bytes:02x?}"
    );
    let mut text = String::new();
    NasmFormatter::new().format(&instruction, &mut text);
    text
}

fn assert_disassembles(bindings: &[(&str, Register)], cases: &[(&str, &str, &str)]) {
    for (mnemonic, operands, expected) in cases {
        let bytes = encode_inline_asm_statement(mnemonic, operands, bindings)
            .unwrap_or_else(|error| panic!("{mnemonic} {operands}: {error:?}"));
        assert_eq!(disassemble(&bytes), *expected, "{mnemonic} {operands}");
    }
}

#[test]
fn compares_against_a_memory_destination() {
    let bindings = [("address", Register::Rax), ("value", Register::Rbx)];
    assert_disassembles(&bindings, &[
        ("cmp.q", "[address], value", "cmp [rax],rbx"),
        ("cmp.b", "[address + 8], value", "cmp [rax+8],bl"),
        ("cmp.d", "[address], 5", "cmp dword [rax],5"),
        ("cmp", "[address], value", "cmp [rax],rbx"),
    ]);
}

#[test]
fn memory_destination_arithmetic_follows_the_scalar_width_rules() {
    let bindings = [("address", Register::Rax), ("value", Register::Rbx)];
    assert_disassembles(&bindings, &[
        ("add", "[address], value", "add [rax],rbx"),
        ("lock_xor", "[address], value", "lock xor [rax],rbx"),
        ("lock_add.32", "[address], 5", "lock add dword [rax],5"),
        ("sub.16", "[address], value", "sub [rax],bx"),
        ("lock_or.8", "[address], value", "lock or [rax],bl"),
        ("adc.q", "[address + 16], 1", "adc qword [rax+10h],1"),
    ]);
    assert_eq!(
        encode_inline_asm_statement("lock_add.q", "value, address", &bindings),
        Err(EncodingError::InvalidOperandShape),
        "a lock prefix needs a memory destination"
    );
}

#[test]
fn explicit_width_forms_accept_numeric_suffixes() {
    let bindings = [
        ("mask", Register::Rax),
        ("port", Register::Rdx),
        ("address", Register::Rbx),
        ("value", Register::Rcx),
    ];
    assert_disassembles(&bindings, &[
        // The 8259 PIC's data ports take one byte: `.8` must not widen it.
        ("out.8", "0x21, mask", "out 21h,al"),
        ("out.8", "port, mask", "out dx,al"),
        ("in.8", "mask, port", "in al,dx"),
        ("out.16", "port, mask", "out dx,ax"),
        ("in.32", "mask, 0x71", "in eax,71h"),
        ("lea.32", "value, [address + 8]", "lea ecx,[rbx+8]"),
        ("xadd.64", "[address], value", "xadd [rbx],rcx"),
        ("xchg.16", "value, [address]", "xchg cx,[rbx]"),
        (
            "lock_cmpxchg.32",
            "[address], value",
            "lock cmpxchg [rbx],ecx",
        ),
        ("cmove.64", "value, address", "cmove rcx,rbx"),
        ("adcx.32", "value, address", "adcx ecx,ebx"),
        ("lock_bts.64", "[address], 3", "lock bts qword [rbx],3"),
        ("rep_stos.8", "rdi, rax, rcx", "rep stosb"),
    ]);
}

#[test]
fn shift_counts_are_an_immediate_or_cl() {
    let bindings = [("value", Register::Rax), ("count", Register::Rbx)];
    assert_disassembles(&bindings, &[
        ("shl.q", "value, 4", "shl rax,4"),
        ("shl.q", "value, cl", "shl rax,cl"),
        ("shr.d", "value", "shr eax,1"),
    ]);
    for (mnemonic, operands) in [
        ("shl.q", "value, count"),
        ("sar.d", "value, rcx"),
        ("rol.q", "value, 1.5"),
    ] {
        assert_eq!(
            encode_inline_asm_statement(mnemonic, operands, &bindings),
            Err(EncodingError::InvalidOperandShape),
            "{mnemonic} {operands} must not become a shift by one"
        );
    }
}

#[test]
fn integer_moves_reject_an_unrecognized_width() {
    let bindings = [("a", Register::Rax), ("b", Register::Rbx)];
    for (mnemonic, operands) in [
        ("mov.x", "a, b"),
        ("mov.y", "a, [b]"),
        ("mov.", "[a], b"),
        ("xor.128", "a, b"),
        ("add.y", "a, 5"),
    ] {
        assert_eq!(
            encode_inline_asm_statement(mnemonic, operands, &bindings),
            Err(EncodingError::InvalidOperandShape),
            "{mnemonic} {operands}"
        );
    }
}

#[test]
fn destructive_packed_forms_reject_a_general_purpose_source() {
    let bindings = [("v", Register::Xmm(1)), ("g", Register::Rax)];
    for mnemonic in [
        "pand.x",
        "por.y",
        "paddw.x",
        "psubw.y",
        "addps.x",
        "packsswb.y",
    ] {
        assert_eq!(
            encode_inline_asm_statement(mnemonic, "v, g", &bindings),
            Err(EncodingError::InvalidOperandShape),
            "{mnemonic}"
        );
    }
}

#[test]
fn every_destructive_packed_integer_form_has_both_widths() {
    let bindings = [("a", Register::Xmm(1)), ("b", Register::Xmm(2))];
    assert_disassembles(&bindings, &[
        ("pxor.x", "a, b", "pxor xmm1,xmm2"),
        ("pxor.y", "a, b", "vpxor ymm1,ymm1,ymm2"),
        ("paddb.x", "a, b", "paddb xmm1,xmm2"),
        ("paddb.y", "a, b", "vpaddb ymm1,ymm1,ymm2"),
        ("por.y", "a, b", "vpor ymm1,ymm1,ymm2"),
    ]);
}

#[test]
fn vector_forms_reject_general_purpose_operands() {
    let bindings = [("v", Register::Xmm(1)), ("g", Register::Rax)];
    for (mnemonic, operands) in [
        ("movss", "g, v"),
        ("addsd", "v, g"),
        ("cmpss", "g, v, 1"),
        ("roundsd", "v, g, 4"),
        ("sqrtss", "g, v"),
        ("roundps.x", "g, v, 1"),
        ("cvtps2dq.y", "v, g"),
        ("blendvps.x", "v, v, v, g"),
        ("broadcastss.y", "v, g"),
        ("extracti128", "g, v, 1"),
        ("gatherdps.y", "v, [g + v*4], g"),
    ] {
        assert_eq!(
            encode_inline_asm_statement(mnemonic, operands, &bindings),
            Err(EncodingError::InvalidOperandShape),
            "{mnemonic} {operands}"
        );
    }
}

#[test]
fn scalar_addresses_allow_unscaled_indices_but_not_vector_or_scaled_stack_indices() {
    let bindings = [("base", Register::Rbx), ("offset", Register::Rcx)];
    assert_disassembles(&bindings, &[
        ("lea.q", "rax, [base + offset - 8]", "lea rax,[rbx+rcx-8]"),
        (
            "lea.q",
            "rax, [offset*2 + base + 8]",
            "lea rax,[rbx+rcx*2+8]",
        ),
        ("lea.q", "rax, [rcx + rsp]", "lea rax,[rsp+rcx]"),
    ]);
    for address in [
        "[base + xmm1]",
        "[base + xmm1*4]",
        "[base + rsp*1]",
        "[base + offset + rdx]",
        "[base - offset]",
        "[base + offset*3]",
        "[base +]",
        "[]",
    ] {
        assert_eq!(
            encode_inline_asm_statement("lea.q", &format!("rax, {address}"), &bindings),
            Err(EncodingError::InvalidOperandShape),
            "{address}"
        );
    }
}

#[test]
fn gather_addresses_require_one_vector_index_and_allow_only_a_scalar_base() {
    assert_disassembles(&[], &[
        (
            "gatherdps.y",
            "ymm0, [ymm1 + rax], ymm2",
            "vgatherdps ymm0,[rax+ymm1],ymm2",
        ),
        (
            "gatherdps.x",
            "xmm0, [rax + xmm1*4], xmm2",
            "vgatherdps xmm0,[rax+xmm1*4],xmm2",
        ),
    ]);
    for address in [
        "[rax]",
        "[rax + rcx*4]",
        "[ymm1 + ymm3*4]",
        "[rax*4 + ymm1]",
    ] {
        assert_eq!(
            encode_inline_asm_statement("gatherdps.y", &format!("ymm0, {address}, ymm2"), &[]),
            Err(EncodingError::InvalidOperandShape),
            "{address}"
        );
    }
}
