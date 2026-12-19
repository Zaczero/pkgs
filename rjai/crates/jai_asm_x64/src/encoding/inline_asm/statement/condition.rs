//! Forms that read the condition flags: conditional moves and sets.

use super::*;

pub(super) fn encode(statement: &Statement) -> Option<Encoded> {
    let count = statement.count();
    Some(match statement.base.as_str() {
        "cmovo" if count == 2 => conditional_move(statement, [
            Code::Cmovo_r16_rm16,
            Code::Cmovo_r32_rm32,
            Code::Cmovo_r64_rm64,
        ]),
        "cmovno" if count == 2 => conditional_move(statement, [
            Code::Cmovno_r16_rm16,
            Code::Cmovno_r32_rm32,
            Code::Cmovno_r64_rm64,
        ]),
        "cmovb" | "cmovc" | "cmovnae" if count == 2 => conditional_move(statement, [
            Code::Cmovb_r16_rm16,
            Code::Cmovb_r32_rm32,
            Code::Cmovb_r64_rm64,
        ]),
        "cmovae" | "cmovnb" | "cmovnc" if count == 2 => conditional_move(statement, [
            Code::Cmovae_r16_rm16,
            Code::Cmovae_r32_rm32,
            Code::Cmovae_r64_rm64,
        ]),
        "cmove" | "cmovz" if count == 2 => conditional_move(statement, [
            Code::Cmove_r16_rm16,
            Code::Cmove_r32_rm32,
            Code::Cmove_r64_rm64,
        ]),
        "cmovne" | "cmovnz" if count == 2 => conditional_move(statement, [
            Code::Cmovne_r16_rm16,
            Code::Cmovne_r32_rm32,
            Code::Cmovne_r64_rm64,
        ]),
        "cmovbe" | "cmovna" if count == 2 => conditional_move(statement, [
            Code::Cmovbe_r16_rm16,
            Code::Cmovbe_r32_rm32,
            Code::Cmovbe_r64_rm64,
        ]),
        "cmova" | "cmovnbe" if count == 2 => conditional_move(statement, [
            Code::Cmova_r16_rm16,
            Code::Cmova_r32_rm32,
            Code::Cmova_r64_rm64,
        ]),
        "cmovs" if count == 2 => conditional_move(statement, [
            Code::Cmovs_r16_rm16,
            Code::Cmovs_r32_rm32,
            Code::Cmovs_r64_rm64,
        ]),
        "cmovns" if count == 2 => conditional_move(statement, [
            Code::Cmovns_r16_rm16,
            Code::Cmovns_r32_rm32,
            Code::Cmovns_r64_rm64,
        ]),
        "cmovp" | "cmovpe" if count == 2 => conditional_move(statement, [
            Code::Cmovp_r16_rm16,
            Code::Cmovp_r32_rm32,
            Code::Cmovp_r64_rm64,
        ]),
        "cmovnp" | "cmovpo" if count == 2 => conditional_move(statement, [
            Code::Cmovnp_r16_rm16,
            Code::Cmovnp_r32_rm32,
            Code::Cmovnp_r64_rm64,
        ]),
        "cmovl" | "cmovnge" if count == 2 => conditional_move(statement, [
            Code::Cmovl_r16_rm16,
            Code::Cmovl_r32_rm32,
            Code::Cmovl_r64_rm64,
        ]),
        "cmovge" | "cmovnl" if count == 2 => conditional_move(statement, [
            Code::Cmovge_r16_rm16,
            Code::Cmovge_r32_rm32,
            Code::Cmovge_r64_rm64,
        ]),
        "cmovle" | "cmovng" if count == 2 => conditional_move(statement, [
            Code::Cmovle_r16_rm16,
            Code::Cmovle_r32_rm32,
            Code::Cmovle_r64_rm64,
        ]),
        "cmovg" | "cmovnle" if count == 2 => conditional_move(statement, [
            Code::Cmovg_r16_rm16,
            Code::Cmovg_r32_rm32,
            Code::Cmovg_r64_rm64,
        ]),
        "seto" if count == 1 => set_condition(statement, Code::Seto_rm8),
        "setno" if count == 1 => set_condition(statement, Code::Setno_rm8),
        "setc" | "setb" if count == 1 => set_condition(statement, Code::Setb_rm8),
        "setae" if count == 1 => set_condition(statement, Code::Setae_rm8),
        "sete" | "setz" if count == 1 => set_condition(statement, Code::Sete_rm8),
        "setne" | "setnz" if count == 1 => set_condition(statement, Code::Setne_rm8),
        "setbe" if count == 1 => set_condition(statement, Code::Setbe_rm8),
        "seta" if count == 1 => set_condition(statement, Code::Seta_rm8),
        "sets" if count == 1 => set_condition(statement, Code::Sets_rm8),
        "setns" if count == 1 => set_condition(statement, Code::Setns_rm8),
        "setp" | "setpe" if count == 1 => set_condition(statement, Code::Setp_rm8),
        "setnp" | "setpo" if count == 1 => set_condition(statement, Code::Setnp_rm8),
        "setl" if count == 1 => set_condition(statement, Code::Setl_rm8),
        "setge" if count == 1 => set_condition(statement, Code::Setge_rm8),
        "setle" if count == 1 => set_condition(statement, Code::Setle_rm8),
        "setg" if count == 1 => set_condition(statement, Code::Setg_rm8),
        _ => return None,
    })
}

fn conditional_move(statement: &Statement, codes: [Code; 3]) -> Encoded {
    let destination = statement.required_register(0)?;
    let (width, code) = statement
        .explicit_width()
        .and_then(|width| Some((width, width.select_from_word(codes)?)))
        .ok_or(EncodingError::InvalidOperandShape)?;
    let destination = width.iced_register(destination)?;
    emit(if statement.is_memory(1) {
        Instruction::with2(code, destination, statement.memory(1)?)
    } else {
        let source = width.iced_register(statement.required_register(1)?)?;
        Instruction::with2(code, destination, source)
    })
}

fn set_condition(statement: &Statement, code: Code) -> Encoded {
    let destination = statement.required_register(0)?;
    emit(Instruction::with1(code, iced_byte_register(destination)?))
}
