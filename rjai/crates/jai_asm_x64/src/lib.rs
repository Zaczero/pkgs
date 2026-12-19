#![forbid(unsafe_code)]

pub use iced_x86::{
    Code as InlineAsmCode, CpuidFeature as InlineAsmCpuidFeature,
    Register as InlineAsmPhysicalRegister,
};
pub mod encoding;
mod inline_asm_contract;
mod inline_asm_plan;
mod register;
mod source;
pub use encoding::EncodingError;
pub use encoding::inline_asm::{
    encode_inline_asm_statement, inline_asm_register, parse_gpr_register, requires_kernel_privilege,
};
pub use inline_asm_contract::{
    ExtendedGpr, INLINE_ASM_FIXED_INSTRUCTIONS, InlineAsmFixedInstruction,
    InlineAsmFixedInstructionKind, InlineAsmFixedOperand, InlineAsmFixedOperandCondition,
    InlineAsmFixedOperandForm, InlineAsmFixedRegister, InlineAsmImplicitClobber,
    InlineAsmOperandRole, InlineAsmRegisterClass, inline_asm_fixed_instruction,
};
pub use inline_asm_plan::{
    InlineAsmBindingConstraint, InlineAsmBindingEffect, InlineAsmByteAccess, InlineAsmByteRanges,
    InlineAsmFeature, InlineAsmInstructionEffects, InlineAsmInstructionPlan, InlineAsmPlanBinding,
    InlineAsmPlanContext, InlineAsmPlanError, InlineAsmRegisterEffect, InlineAsmVectorWidth,
    select_inline_asm_plan, select_inline_asm_plan_with_context,
};
pub use register::{Register, RegisterClass, register_supports_class};
pub use source::{
    InvalidFixedRegister, inline_asm_auto_pin_for_local_name, inline_asm_fixed_register_for_class,
    inline_asm_immediate_candidate, inline_asm_implicit_binding_class,
    inline_asm_transfer_destination, parse_inline_asm_fixed_register,
};
