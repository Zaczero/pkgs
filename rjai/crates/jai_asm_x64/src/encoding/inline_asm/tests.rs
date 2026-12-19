use super::*;

mod inline_asm_forms;

#[test]
fn memory_operand_rejects_negative_or_duplicate_register_terms() {
    let incorrect = ["[rax-rcx*2]", "[rax+rcx*2+rdx*4]", "[rax*2-rcx]"]
        .into_iter()
        .filter(|address| {
            !matches!(
                encode_inline_asm_statement("mov.q", &format!("rbx, {address}"), &[]),
                Err(EncodingError::InvalidOperandShape)
            )
        })
        .collect::<Vec<_>>();
    assert!(incorrect.is_empty(), "did not reject: {incorrect:?}");
}

#[test]
fn memory_operand_encodes_signed_displacements() {
    for address in [
        "[rax+rcx*2-8]",
        "[rax + rcx * 2 - 0x8]",
        "[-8 + rcx*2 + rax]",
    ] {
        assert_eq!(
            encode_inline_asm_statement("mov.q", &format!("rbx, {address}"), &[]).unwrap(),
            [0x48, 0x8B, 0x5C, 0x48, 0xF8],
            "{address}",
        );
    }
}
