use jai_jir::{Function, InlineAsmRegion, InlineAsmStatementKind, InstructionKind};

use crate::CodegenError;
pub(crate) fn template(region: &InlineAsmRegion) -> Result<String, CodegenError> {
    let mut instructions = Vec::new();
    for statement in &region.statements {
        match statement.kind {
            InlineAsmStatementKind::Instruction => {
                let plan = statement.plan.as_ref().ok_or_else(|| {
                    CodegenError::InvalidFunction(
                        "selected inline-assembly instruction has no plan".into(),
                    )
                })?;
                instructions.push(plan.llvm_intel_template());
            },
            InlineAsmStatementKind::Binding
            | InlineAsmStatementKind::Pin
            | InlineAsmStatementKind::Empty => {},
            InlineAsmStatementKind::Unknown => {
                return Err(CodegenError::InvalidFunction(
                    "inline-assembly region contains an unselected statement".into(),
                ));
            },
        }
    }
    Ok(instructions.join("\n"))
}

/// A scratch register has no LLVM value crossing the asm boundary. Request
/// an XMM allocator slot even for a YMM scratch: the instruction template's
/// `:t` modifier names its YMM alias. This keeps AVX inside the authored asm
/// without requiring AVX in the surrounding function. Preserve full transport
/// for pinned registers and for any live input or writeback.
pub(crate) fn carrier_extent(
    class: jai_asm_x64::InlineAsmRegisterClass,
    extent: u8,
    pinned: bool,
    input: bool,
    writeback: bool,
) -> u8 {
    if class == jai_asm_x64::InlineAsmRegisterClass::Vec
        && extent == 32
        && !pinned
        && !input
        && !writeback
    {
        16
    } else {
        extent
    }
}

/// The return instruction in a naked body belongs to its own call frame.
/// LLVM's always-inliner honors site overrides even on naked noinline bodies,
/// so both definition and call attributes must respect this boundary.
#[derive(Default)]
pub(super) struct NakedBodies(std::collections::BTreeSet<String>);

impl NakedBodies {
    pub(super) fn collect<'a>(
        emitter: &crate::LlvmModuleEmitter<'_>,
        bodies: impl IntoIterator<Item = (&'a str, &'a Function)>,
    ) -> Result<Self, CodegenError> {
        let mut names = Self::default();
        for (name, body) in bodies {
            if body.is_raw_body() {
                names.0.insert(emitter.symbol(name));
            } else if body.flags.policy.is_no_call() {
                return Err(CodegenError::InvalidFunction(
                    "non-raw #no_call body".into(),
                ));
            }
        }
        if !names.0.is_empty() {
            for (source, alias) in emitter.program_exports.iter() {
                if names.contains(emitter, source) {
                    names.0.insert(emitter.symbol(alias));
                }
            }
        }
        Ok(names)
    }

    pub(super) fn contains(&self, emitter: &crate::LlvmModuleEmitter<'_>, name: &str) -> bool {
        !self.0.is_empty() && self.0.contains(&emitter.symbol(name))
    }

    pub(super) fn may_force_inline(
        &self,
        emitter: &crate::LlvmModuleEmitter<'_>,
        caller: &Function,
        callee: &jai_jir::Callee,
    ) -> Result<bool, CodegenError> {
        if self.0.is_empty() {
            return Ok(true);
        }
        let name = match callee {
            jai_jir::Callee::Direct { symbol, .. } => symbol.as_str(),
            jai_jir::Callee::Indirect { value, .. } => {
                match crate::body::defining_instruction(caller, *value).map(|inst| &inst.kind) {
                    Some(InstructionKind::FunctionRef { symbol, .. }) => symbol.as_str(),
                    Some(InstructionKind::Constant { constant }) => {
                        match emitter.constants.get(*constant) {
                            Some(
                                crate::ConstantValue::Procedure {
                                    symbol, callable, ..
                                }
                                | crate::ConstantValue::ProcedureAddress {
                                    symbol, callable, ..
                                },
                            ) => emitter.callable_constant_symbol(callable, symbol)?,
                            _ => return Ok(false),
                        }
                    },
                    // Substitution during inlining may expose a naked callee.
                    _ => return Ok(false),
                }
            },
        };
        Ok(!self.contains(emitter, name))
    }
}

pub(crate) fn raw_bytes(bytes: &[u8]) -> String {
    let bytes = bytes
        .iter()
        .map(|byte| format!("0x{byte:02x}"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(".byte {bytes}")
}

/// A mixed raw fragment has no Jai-value/register binding, so every
/// allocatable register except SP and FP is a clobber across the in-place site.
pub(crate) fn raw_byte_clobbers(target: jai_semantic_model::Target) -> Option<String> {
    let mut clobbers = vec!["~{memory}".to_owned()];
    match target.cpu() {
        jai_semantic_model::TargetCpu::X64 => {
            for register in [
                "rax", "rbx", "rcx", "rdx", "rsi", "rdi", "r8", "r9", "r10", "r11", "r12", "r13",
                "r14", "r15",
            ] {
                clobbers.push(format!("~{{{register}}}"));
            }
            for register in 0..8 {
                clobbers.push(format!("~{{mm{register}}}"));
                clobbers.push(format!("~{{st({register})}}"));
                clobbers.push(format!("~{{k{register}}}"));
                clobbers.push(format!("~{{tmm{register}}}"));
            }
            for register in 0..4 {
                clobbers.push(format!("~{{bnd{register}}}"));
            }
            for register in 0..32 {
                clobbers.push(format!("~{{zmm{register}}}"));
            }
            clobbers.extend(
                ["dirflag", "fpsr", "flags", "mxcsr", "pkru"]
                    .into_iter()
                    .map(|register| format!("~{{{register}}}")),
            );
        },
        jai_semantic_model::TargetCpu::Arm64 => {
            for register in (0..=28).chain(std::iter::once(30)) {
                // Darwin and Windows reserve x18 for the platform. It is not a scratch
                // register; a clobber list cannot make such code valid.
                if register != 18 || target.os() == jai_semantic_model::TargetOs::Linux {
                    clobbers.push(format!("~{{x{register}}}"));
                }
            }
            for register in 0..32 {
                clobbers.push(format!("~{{v{register}}}"));
                clobbers.push(format!("~{{z{register}}}"));
            }
            for register in 0..16 {
                clobbers.push(format!("~{{p{register}}}"));
            }
            clobbers.extend(
                ["fpcr", "fpsr", "cc", "ffr", "za", "zt0"]
                    .into_iter()
                    .map(|register| format!("~{{{register}}}")),
            );
        },
        _ => return None,
    }
    Some(clobbers.join(","))
}
