//! Inline assembly at compile time: assembled once, then run on the
//! processor.
//!
//! The machine's memory is the process's memory, so a region reads and
//! writes the same bytes it will at runtime and needs no interpretation of
//! its own. Around the region's own instructions the machine assembles a
//! prologue that loads each binding from a buffer in the caller's frame and
//! an epilogue that stores them back, so a binding's value crosses in and out
//! by its register.
//!
//! Instructions whose result is not a property of the program are refused,
//! since compile-time results have to be reproducible.

use jai_asm_x64::{
    InlineAsmFeature, InlineAsmFixedRegister, InlineAsmPhysicalRegister, InlineAsmRegisterClass,
    Register, inline_asm_register, select_inline_asm_plan,
};
use jai_jir::InlineAsmRegion;
use jai_memory::ExecutableCode;

use super::Fault;
use super::decode::{Kind, Slot};

/// One assembled region: where its code lives and how values cross.
pub(super) struct AsmSite {
    code: ExecutableCode,
    /// Offset of the transfer buffer in the frame's stack block.
    pub(super) buffer: u64,
    pub(super) bytes: u64,
    /// Value slot and buffer offset of each input, in binding order.
    pub(super) inputs: Vec<(Slot, u64, u32)>,
    /// Value slot, buffer offset, byte count and kind of each result.
    pub(super) results: Vec<(Slot, u64, u32, Kind)>,
}

impl AsmSite {
    /// Run the region over the transfer buffer at `buffer`.
    ///
    /// # Safety
    /// The caller must keep the frame backing the transfer buffer live and
    /// exclude conflicting access until the assembled code returns.
    pub(super) unsafe fn run(
        &self,
        buffer: u64,
        fp: &jai_ffi::NativeEnvironment,
    ) -> Result<(), Fault> {
        #[cfg(target_arch = "x86_64")]
        {
            // SAFETY: forwarded from the caller's frame/lifetime contract; the
            // assembler constructed this code from the validated inline region.
            unsafe { jai_ffi::call_assembly(self.code.address(), buffer, fp) };
            Ok(())
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            let _ = (&self.code, buffer, fp);
            unreachable!("assemble rejects x86-64 execution on this host")
        }
    }
}

/// A binding's place in the transfer buffer.
pub(super) struct AsmBinding {
    pub(super) offset: u64,
    pub(super) size: u32,
}

pub(super) struct AsmBufferLayout {
    pub(super) bindings: Vec<AsmBinding>,
    pub(super) bytes: u64,
}

/// Registers that hold a value only across one call; the epilogue restores
/// every other register the region may name.
const VOLATILE_GPRS: [&str; 8] = ["rax", "rcx", "rdx", "rsi", "r8", "r9", "r10", "r11"];

pub(super) fn buffer_layout(region: &InlineAsmRegion) -> Result<AsmBufferLayout, Fault> {
    let mut bindings = Vec::with_capacity(region.bindings.len());
    let mut end = 0u64;
    for (slot, binding) in region.bindings.iter().enumerate() {
        let size = match binding.class {
            InlineAsmRegisterClass::Vec => u32::from(
                region
                    .binding_transport_extent(slot as u32)
                    .ok_or_else(|| Fault::new("vector inline-assembly binding has no extent"))?,
            ),
            InlineAsmRegisterClass::Gpr => 8,
            other => {
                return Err(Fault::new(format!(
                    "compile-time inline assembly does not bind a {other:?} register"
                )));
            },
        };
        let alignment = if binding.class == InlineAsmRegisterClass::Vec {
            16
        } else {
            8
        };
        let offset = end
            .checked_add(alignment - 1)
            .map(|value| value & !(alignment - 1))
            .ok_or_else(|| Fault::new("inline-assembly buffer layout overflows"))?;
        end = offset
            .checked_add(u64::from(size))
            .ok_or_else(|| Fault::new("inline-assembly buffer layout overflows"))?;
        bindings.push(AsmBinding { offset, size });
    }
    Ok(AsmBufferLayout {
        bindings,
        bytes: end,
    })
}

/// Instructions a compile-time run must not execute, and why.
fn refused(operation: &str) -> Option<String> {
    match operation {
        "syscall" => {
            Some("compile-time syscall is not allowed; use a libc syscall function instead".into())
        },
        // FS/GS bases belong to the compiling thread, not the
        // program target; writes can also corrupt the compiler's TLS.
        "rdfsbase" | "rdgsbase" => Some(format!(
            "compile-time {operation} reads the compiling thread's segment base, not the program's"
        )),
        "wrfsbase" | "wrgsbase" => Some(format!(
            "compile-time {operation} would change the compiler thread's segment base"
        )),
        "rdrand" | "rdseed" => Some(format!(
            "compile-time {operation} is nondeterministic and is only available in native execution"
        )),
        "xgetbv" => Some(format!(
            "compile-time {operation} depends on privileged host control state"
        )),
        "cpuid" | "rdtsc" | "rdtscp" | "rdpmc" => Some(format!(
            "compile-time {operation} reports the compiling processor, not the program's"
        )),
        _ => None,
    }
}

/// CPUID, OS-managed vector state, and Linux's userspace FSGSBASE grant for
/// one host. The predicate is pure so admission controls can vary each source
/// of capability without executing instructions or changing the host.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct X86HostCapabilities {
    leaf1_ecx: u32,
    leaf1_edx: u32,
    leaf7_ebx: u32,
    leaf7_ecx: u32,
    leaf7_edx: u32,
    extended_leaf1_ecx: u32,
    extended_leaf1_edx: u32,
    xcr0: u64,
    fsgsbase_os_enabled: bool,
}

impl X86HostCapabilities {
    #[cfg(target_arch = "x86_64")]
    fn current() -> Self {
        use std::arch::x86_64::{__cpuid, __cpuid_count};

        let maximum_basic_leaf = __cpuid(0).eax;
        let maximum_extended_leaf = __cpuid(0x8000_0000).eax;
        let (leaf1_ecx, leaf1_edx) = if maximum_basic_leaf >= 1 {
            let leaf = __cpuid_count(1, 0);
            (leaf.ecx, leaf.edx)
        } else {
            (0, 0)
        };
        let (leaf7_ebx, leaf7_ecx, leaf7_edx) = if maximum_basic_leaf >= 7 {
            let leaf = __cpuid_count(7, 0);
            (leaf.ebx, leaf.ecx, leaf.edx)
        } else {
            (0, 0, 0)
        };
        let (extended_leaf1_ecx, extended_leaf1_edx) = if maximum_extended_leaf >= 0x8000_0001 {
            let leaf = __cpuid_count(0x8000_0001, 0);
            (leaf.ecx, leaf.edx)
        } else {
            (0, 0)
        };
        let xcr0 = read_xcr0(leaf1_ecx);

        Self {
            leaf1_ecx,
            leaf1_edx,
            leaf7_ebx,
            leaf7_ecx,
            leaf7_edx,
            extended_leaf1_ecx,
            extended_leaf1_edx,
            xcr0,
            fsgsbase_os_enabled: jai_memory::linux_x86_fsgsbase_enabled(),
        }
    }

    #[cfg(not(target_arch = "x86_64"))]
    fn current() -> Self {
        Self::default()
    }

    fn supports(self, feature: InlineAsmFeature) -> bool {
        use InlineAsmFeature as Feature;

        match feature {
            Feature::Baseline => cfg!(target_arch = "x86_64"),
            Feature::Adx => self.leaf7_ebx & (1 << 19) != 0,
            Feature::Aes => self.leaf1_ecx & (1 << 25) != 0,
            Feature::Avx => self.leaf1_ecx & (1 << 28) != 0 && self.avx_state_enabled(),
            Feature::Avx2 => self.leaf7_ebx & (1 << 5) != 0 && self.avx_state_enabled(),
            Feature::Avx512F => self.leaf7_ebx & (1 << 16) != 0 && self.avx512_state_enabled(),
            Feature::Bmi1 => self.leaf7_ebx & (1 << 3) != 0,
            Feature::Bmi2 => self.leaf7_ebx & (1 << 8) != 0,
            Feature::Clflush => self.leaf1_edx & (1 << 19) != 0,
            Feature::Clflushopt => self.leaf7_ebx & (1 << 23) != 0,
            Feature::Clwb => self.leaf7_ebx & (1 << 24) != 0,
            Feature::Cx16 => self.leaf1_ecx & (1 << 13) != 0,
            Feature::Fma => self.leaf1_ecx & (1 << 12) != 0 && self.avx_state_enabled(),
            Feature::Fsgsbase => self.leaf7_ebx & 1 != 0 && self.fsgsbase_os_enabled,
            Feature::Lzcnt => self.extended_leaf1_ecx & (1 << 5) != 0,
            Feature::Mmx => self.leaf1_edx & (1 << 23) != 0,
            Feature::Movbe => self.leaf1_ecx & (1 << 22) != 0,
            Feature::Pclmulqdq => self.leaf1_ecx & (1 << 1) != 0,
            Feature::Popcnt => self.leaf1_ecx & (1 << 23) != 0,
            Feature::Prefetchw => self.extended_leaf1_ecx & (1 << 8) != 0,
            // RDPMC also depends on CR4.PCE; compile-time execution refuses
            // it as host-dependent before this admission check.
            Feature::Rdpmc => false,
            Feature::Rdrand => self.leaf1_ecx & (1 << 30) != 0,
            Feature::Rdseed => self.leaf7_ebx & (1 << 18) != 0,
            Feature::Rdtscp => rdtscp_is_enabled(self.extended_leaf1_edx),
            Feature::Serialize => serialize_is_enabled(self.leaf7_edx),
            Feature::Sha => self.leaf7_ebx & (1 << 29) != 0,
            Feature::Sse => self.leaf1_edx & (1 << 25) != 0,
            Feature::Sse2 => self.leaf1_edx & (1 << 26) != 0,
            Feature::Sse3 => self.leaf1_ecx & 1 != 0,
            Feature::Ssse3 => self.leaf1_ecx & (1 << 9) != 0,
            Feature::Sse4_1 => self.leaf1_ecx & (1 << 19) != 0,
            Feature::Sse4_2 => self.leaf1_ecx & (1 << 20) != 0,
            Feature::Tsc => tsc_is_enabled(self.leaf1_edx),
            Feature::Vpclmulqdq => self.leaf7_ecx & (1 << 10) != 0 && self.avx_state_enabled(),
            Feature::Xsave => xsave_is_enabled(self.leaf1_ecx),
            Feature::Unsupported(_) => false,
        }
    }

    fn avx_state_enabled(self) -> bool {
        xsave_is_enabled(self.leaf1_ecx) && self.xcr0 & 0x6 == 0x6
    }

    fn avx512_state_enabled(self) -> bool {
        self.avx_state_enabled() && self.xcr0 & 0xE0 == 0xE0
    }
}

/// Whether the compiling processor can execute a selected requirement now.
#[cfg(all(test, target_arch = "x86_64"))]
pub(super) fn host_has_feature(feature: InlineAsmFeature) -> bool {
    X86HostCapabilities::current().supports(feature)
}

#[cfg(target_arch = "x86_64")]
fn read_xcr0(leaf1_ecx: u32) -> u64 {
    if !xsave_is_enabled(leaf1_ecx) {
        return 0;
    }
    // SAFETY: CPUID reports both XSAVE and OSXSAVE, enabling XGETBV for XCR0.
    unsafe { std::arch::x86_64::_xgetbv(0) }
}

fn xsave_is_enabled(leaf1_ecx: u32) -> bool {
    const XSAVE: u32 = 1 << 26;
    const OSXSAVE: u32 = 1 << 27;
    leaf1_ecx & (XSAVE | OSXSAVE) == (XSAVE | OSXSAVE)
}

fn tsc_is_enabled(leaf1_edx: u32) -> bool {
    leaf1_edx & (1 << 4) != 0
}

fn rdtscp_is_enabled(extended_leaf1_edx: u32) -> bool {
    extended_leaf1_edx & (1 << 27) != 0
}

fn serialize_is_enabled(leaf7_edx: u32) -> bool {
    leaf7_edx & (1 << 14) != 0
}

/// Assemble `region`, giving each binding a register and a place in the
/// transfer buffer at `buffer` in the caller's frame.
pub(super) fn assemble(
    region: &InlineAsmRegion,
    buffer: u64,
    layout: AsmBufferLayout,
) -> Result<(AsmSite, Vec<AsmBinding>), Fault> {
    // The encoder and buffer prologue are x86-64 even for regions without
    // explicit CPU features. Never publish them for native execution on ARM.
    if !cfg!(target_arch = "x86_64") {
        return Err(Fault::new(
            "compile-time x86-64 inline assembly requires an x86-64 compiler host",
        ));
    }
    assemble_with_host_capabilities(region, buffer, layout, X86HostCapabilities::current())
}

fn assemble_with_host_capabilities(
    region: &InlineAsmRegion,
    buffer: u64,
    layout: AsmBufferLayout,
    capabilities: X86HostCapabilities,
) -> Result<(AsmSite, Vec<AsmBinding>), Fault> {
    let mut taken = Vec::new();
    let mut registers = Vec::new();
    let mut fixed_registers = region
        .bindings
        .iter()
        .map(|binding| binding.fixed_register)
        .collect::<Vec<_>>();
    for pin in &region.pins {
        let slot = region
            .bindings
            .iter()
            .position(|binding| binding.name == pin.name)
            .ok_or_else(|| {
                Fault::new(format!("inline assembly pin `{}` has no binding", pin.name))
            })?;
        set_binding_register(&mut fixed_registers, slot, pin.register)?;
    }
    for constraint in region
        .statements
        .iter()
        .filter_map(|statement| statement.plan.as_ref())
        .flat_map(|plan| plan.binding_constraints())
    {
        set_binding_register(
            &mut fixed_registers,
            constraint.slot as usize,
            constraint.fixed_register,
        )?;
    }
    // A pinned register is the binding's no matter where it is declared, so
    // a free binding takes only what no pin claims.
    let pinned = fixed_registers
        .iter()
        .filter_map(|register| register.map(|fixed| fixed.to_string()))
        .collect::<Vec<_>>();
    let mut reserved_vectors = fixed_registers
        .iter()
        .filter_map(|register| match register {
            Some(InlineAsmFixedRegister::Vec(index)) => Some(*index),
            _ => None,
        })
        .collect::<std::collections::BTreeSet<_>>();
    reserved_vectors.extend(
        region
            .statements
            .iter()
            .filter_map(|statement| statement.plan.as_ref())
            .flat_map(|plan| &plan.effects().registers)
            .filter_map(|effect| Register::from_physical(effect.register))
            .filter_map(|register| match register {
                Register::Xmm(index) => Some(index),
                _ => None,
            }),
    );
    let mut volatile = VOLATILE_GPRS
        .iter()
        .filter(|name| !pinned.iter().any(|pin| pin == *name));
    for (binding, fixed_register) in region.bindings.iter().zip(&fixed_registers) {
        let name = match (*fixed_register, binding.class) {
            (Some(fixed), _) => fixed.to_string(),
            (None, InlineAsmRegisterClass::Gpr) => volatile
                .next()
                .copied()
                .ok_or_else(|| {
                    Fault::new("this region needs more registers than the machine assigns")
                })?
                .to_owned(),
            (None, InlineAsmRegisterClass::Vec) => {
                let index = (0..16)
                    .find(|index| !reserved_vectors.contains(index))
                    .ok_or_else(|| {
                        Fault::new(
                            "this region needs more vector registers than the machine assigns",
                        )
                    })?;
                reserved_vectors.insert(index);
                format!("xmm{index}")
            },
            (None, other) => {
                return Err(Fault::new(format!(
                    "compile-time inline assembly does not bind a {other:?} register"
                )));
            },
        };
        if taken.contains(&name) {
            return Err(Fault::new(format!(
                "inline assembly binds `{}` to {name}, which is already in use",
                binding.name
            )));
        }
        taken.push(name.clone());
        let register = inline_asm_register(&name)
            .ok_or_else(|| Fault::new(format!("`{name}` is not a register")))?;
        registers.push((name, register));
    }
    let assigned_registers = registers
        .iter()
        .map(|(_, register)| *register)
        .collect::<Vec<_>>();
    let physical_register_names = registers
        .iter()
        .map(|(name, _)| name.as_str())
        .collect::<Vec<_>>();
    let body_gprs = region
        .statements
        .iter()
        .filter_map(|statement| statement.plan.as_ref())
        .flat_map(|plan| &plan.effects().registers)
        .filter_map(|effect| physical_gpr_name(effect.register))
        .collect::<std::collections::BTreeSet<_>>();
    let places = layout.bindings;
    // Keep the transfer base out of every selected plan and allocated binding.
    let buffer_register = (!places.is_empty())
        .then(|| {
            [
                "r15", "r14", "r13", "r12", "rbx", "rbp", "r11", "r10", "r9", "r8", "rdi",
                "rsi", "rdx", "rcx", "rax",
            ]
            .into_iter()
            .find(|candidate| {
                !taken.iter().any(|name| name == candidate) && !body_gprs.contains(candidate)
            })
            .ok_or_else(|| {
                Fault::new(
                    "compile-time inline assembly uses every register needed for its transfer buffer",
                )
            })
        })
        .transpose()?;
    let mut code = prologue(buffer_register)?;
    for (index, (binding, place)) in region.bindings.iter().zip(&places).enumerate() {
        code.extend(transfer(
            binding.class,
            physical_register_names[index],
            buffer_register.expect("a binding needs a transfer buffer"),
            place.offset,
            place.size,
            true,
        )?);
    }
    code.extend(body(region, &assigned_registers)?);
    if let Some(missing) = region
        .required_features()
        .into_iter()
        .find(|feature| !capabilities.supports(*feature))
    {
        return Err(Fault::new(format!(
            "compile-time inline assembly needs {missing:?}, which the compiling processor lacks"
        )));
    }
    for (index, (binding, place)) in region.bindings.iter().zip(&places).enumerate() {
        code.extend(transfer(
            binding.class,
            physical_register_names[index],
            buffer_register.expect("a binding needs a transfer buffer"),
            place.offset,
            place.size,
            false,
        )?);
    }
    code.extend(epilogue());
    let site = AsmSite {
        code: ExecutableCode::new(&code)
            .map_err(|error| Fault::new(format!("cannot place inline assembly: {error:?}")))?,
        buffer,
        bytes: layout.bytes,
        inputs: Vec::new(),
        results: Vec::new(),
    };
    Ok((site, places))
}

fn set_binding_register(
    registers: &mut [Option<InlineAsmFixedRegister>],
    slot: usize,
    register: InlineAsmFixedRegister,
) -> Result<(), Fault> {
    let Some(current) = registers.get_mut(slot) else {
        return Err(Fault::new(
            "inline assembly plan refers to a missing binding slot",
        ));
    };
    if current.is_some_and(|current| current != register) {
        return Err(Fault::new(
            "inline assembly binding has conflicting fixed registers",
        ));
    }
    *current = Some(register);
    Ok(())
}

fn physical_gpr_name(register: InlineAsmPhysicalRegister) -> Option<&'static str> {
    use InlineAsmPhysicalRegister as R;
    match register.full_register() {
        R::RAX => Some("rax"),
        R::RCX => Some("rcx"),
        R::RDX => Some("rdx"),
        R::RBX => Some("rbx"),
        R::RSP => Some("rsp"),
        R::RBP => Some("rbp"),
        R::RSI => Some("rsi"),
        R::RDI => Some("rdi"),
        R::R8 => Some("r8"),
        R::R9 => Some("r9"),
        R::R10 => Some("r10"),
        R::R11 => Some("r11"),
        R::R12 => Some("r12"),
        R::R13 => Some("r13"),
        R::R14 => Some("r14"),
        R::R15 => Some("r15"),
        _ => None,
    }
}

/// Encode the selected instruction plans in source order.
fn body(region: &InlineAsmRegion, assigned_registers: &[Register]) -> Result<Vec<u8>, Fault> {
    let mut code = Vec::new();
    for statement in &region.statements {
        match statement.kind {
            jai_jir::InlineAsmStatementKind::Instruction => {},
            jai_jir::InlineAsmStatementKind::Binding
            | jai_jir::InlineAsmStatementKind::Pin
            | jai_jir::InlineAsmStatementKind::Empty => continue,
            jai_jir::InlineAsmStatementKind::Unknown => {
                return Err(Fault::new(
                    "compile-time inline assembly has an unknown statement",
                ));
            },
        }
        let plan = statement
            .plan
            .as_ref()
            .ok_or_else(|| Fault::new("compile-time inline assembly has no selected plan"))?;
        let operation = plan.operation();
        if let Some(message) = refused(operation) {
            return Err(Fault::new(message));
        }
        if plan.effects().privileged {
            return Err(Fault::new(format!(
                "compile-time {operation} needs kernel privilege, which the compiler does not run with"
            )));
        }
        let source = region.statement_text(statement).unwrap_or_default();
        code.extend(
            plan.encode(assigned_registers)
                .map_err(|error| Fault::new(format!("cannot assemble `{source}`: {error:?}")))?,
        );
    }
    Ok(code)
}

/// A binding's move between its register and the transfer buffer.
fn transfer(
    class: InlineAsmRegisterClass,
    name: &str,
    buffer_register: &str,
    offset: u64,
    size: u32,
    load: bool,
) -> Result<Vec<u8>, Fault> {
    let place = format!("[{buffer_register} + {offset}]");
    let vector_name = if class == InlineAsmRegisterClass::Vec && size == 32 {
        name.strip_prefix("xmm")
            .map(|index| format!("ymm{index}"))
            .ok_or_else(|| Fault::new(format!("`{name}` is not a vector register")))?
    } else {
        name.to_owned()
    };
    let (mnemonic, register_operand, memory_operand) = match (class, load) {
        (InlineAsmRegisterClass::Vec, true) if size == 32 => ("movdqu.y", vector_name, place),
        (InlineAsmRegisterClass::Vec, false) if size == 32 => ("movdqu.y", vector_name, place),
        (InlineAsmRegisterClass::Vec, true) => ("movdqu.x", vector_name, place),
        (InlineAsmRegisterClass::Vec, false) => ("movdqu.x", vector_name, place),
        (_, true) => ("mov.q", name.to_owned(), place),
        (_, false) => ("mov.q", name.to_owned(), place),
    };
    let operands = if load {
        [register_operand.as_str(), memory_operand.as_str()]
    } else {
        [memory_operand.as_str(), register_operand.as_str()]
    };
    let plan = select_inline_asm_plan(mnemonic, &operands, &[]).map_err(|error| {
        Fault::new(format!(
            "cannot pass `{name}` to inline assembly: {error:?}"
        ))
    })?;
    plan.encode(&[]).map_err(|error| {
        Fault::new(format!(
            "cannot pass `{name}` to inline assembly: {error:?}"
        ))
    })
}

/// Save the registers a called procedure must preserve, keep the stack
/// aligned, and hold the buffer's address (the first argument) for the run.
fn prologue(buffer_register: Option<&str>) -> Result<Vec<u8>, Fault> {
    let mut code = vec![
        0x53, // push rbx
        0x55, // push rbp
        0x41, 0x54, // push r12
        0x41, 0x55, // push r13
        0x41, 0x56, // push r14
        0x41, 0x57, // push r15
        0x48, 0x83, 0xEC, 0x08, // sub rsp, 8
    ];
    if let Some(buffer_register) = buffer_register {
        let plan =
            select_inline_asm_plan("mov.q", &[buffer_register, "rdi"], &[]).map_err(|error| {
                Fault::new(format!("cannot set the inline-assembly buffer: {error:?}"))
            })?;
        code.extend(plan.encode(&[]).map_err(|error| {
            Fault::new(format!("cannot set the inline-assembly buffer: {error:?}"))
        })?);
    }
    Ok(code)
}

fn epilogue() -> Vec<u8> {
    vec![
        0x48, 0x83, 0xC4, 0x08, // add rsp, 8
        0x41, 0x5F, // pop r15
        0x41, 0x5E, // pop r14
        0x41, 0x5D, // pop r13
        0x41, 0x5C, // pop r12
        0x5D, // pop rbp
        0x5B, // pop rbx
        0xC3, // ret
    ]
}

#[cfg(test)]
mod tests {
    use jai_base::TextRange;
    use jai_jir::{InlineAsmOperand, InlineAsmStatement, InlineAsmStatementKind};

    use super::*;

    fn region_with_plan(
        body: &str,
        operation: &str,
        operands: &[&str],
        declared_features: Vec<InlineAsmFeature>,
    ) -> InlineAsmRegion {
        InlineAsmRegion {
            body_range: TextRange::new(0, body.len()),
            feature_range: None,
            body: body.into(),
            bindings: Vec::new(),
            pins: Vec::new(),
            declared_features,
            statements: vec![InlineAsmStatement {
                kind: InlineAsmStatementKind::Instruction,
                range: TextRange::new(0, body.len()),
                mnemonic: None,
                width: None,
                operands: Vec::<InlineAsmOperand>::new(),
                plan: Some(select_inline_asm_plan(operation, operands, &[]).unwrap()),
            }],
        }
    }

    fn statement_with_plan(
        body: &str,
        plan: jai_asm_x64::InlineAsmInstructionPlan,
    ) -> InlineAsmStatement {
        InlineAsmStatement {
            kind: InlineAsmStatementKind::Instruction,
            range: TextRange::new(0, body.len()),
            mnemonic: None,
            width: None,
            operands: Vec::new(),
            plan: Some(plan),
        }
    }

    fn rejects_host_admission(
        region: &InlineAsmRegion,
        capabilities: X86HostCapabilities,
        feature: &str,
    ) {
        let layout = buffer_layout(region).unwrap();
        let Err(fault) = assemble_with_host_capabilities(region, 0, layout, capabilities) else {
            panic!("host admission must reject missing {feature}");
        };
        assert!(
            fault.message.contains(feature),
            "expected {feature} rejection, got {}",
            fault.message
        );
    }

    #[test]
    fn ctfe_executes_the_selected_plan_without_reparsing_region_text() {
        let region = region_with_plan("this is deliberately not assembler", "nop", &[], Vec::new());

        assert_eq!(body(&region, &[]).unwrap(), [0x90]);
    }

    #[cfg(all(target_arch = "x86_64", target_os = "linux"))]
    #[test]
    fn separate_asm_sites_exchange_one_guest_environment_without_altering_rust_controls() {
        let setter = region_with_plan("ldmxcsr [rdi]", "ldmxcsr", &["[rdi]"], Vec::new());
        let getter = region_with_plan("stmxcsr [rdi]", "stmxcsr", &["[rdi]"], Vec::new());
        let (setter, _) = assemble(&setter, 0, buffer_layout(&setter).unwrap()).unwrap();
        let (getter, _) = assemble(&getter, 0, buffer_layout(&getter).unwrap()).unwrap();
        let guest = jai_ffi::NativeEnvironment::ordinary();
        let other = jai_ffi::NativeEnvironment::ordinary();
        let desired = 0x3FC0u32;
        let mut observed = 0u32;
        // SAFETY: these selected leaves only read/write their live first-argument
        // u32; their code and each backing word remain owned through return.
        unsafe {
            setter.run((&raw const desired) as u64, &guest).unwrap();
            getter.run((&raw mut observed) as u64, &guest).unwrap();
        }
        assert_eq!(observed & !63, desired);
        assert_eq!(guest.snapshot().mxcsr() & !63, desired);
        // SAFETY: the same getter writes only this exclusively owned word.
        unsafe {
            getter.run((&raw mut observed) as u64, &other).unwrap();
        }
        assert_eq!(observed & !63, 0x1F80);
        let mut physical = 0u32;
        // SAFETY: observing MXCSR does not alter the Rust thread's environment.
        unsafe {
            std::arch::asm!(
                "stmxcsr [{word}]",
                word = in(reg) &raw mut physical,
                options(nostack, preserves_flags),
            );
        }
        assert_eq!(physical & !63, 0x1F80);
    }

    #[test]
    fn host_feature_admission_uses_a_synthetic_snapshot_before_code_publication() {
        let region = region_with_plan("nop", "nop", &[], vec![InlineAsmFeature::Avx]);
        rejects_host_admission(&region, X86HostCapabilities::default(), "Avx");
    }

    #[test]
    fn snapshot_separates_fsgsbase_cpu_and_os_grants() {
        const FXSR: u32 = 1 << 24;
        const FSGSBASE: u32 = 1;

        let cpu_only = X86HostCapabilities {
            leaf1_edx: FXSR,
            leaf7_ebx: FSGSBASE,
            fsgsbase_os_enabled: false,
            ..X86HostCapabilities::default()
        };
        assert!(!cpu_only.supports(InlineAsmFeature::Fsgsbase));

        let os_enabled = X86HostCapabilities {
            fsgsbase_os_enabled: true,
            ..cpu_only
        };
        assert!(os_enabled.supports(InlineAsmFeature::Fsgsbase));

        let os_without_cpu = X86HostCapabilities {
            leaf7_ebx: 0,
            ..os_enabled
        };
        assert!(!os_without_cpu.supports(InlineAsmFeature::Fsgsbase));
    }

    #[cfg(not(target_arch = "x86_64"))]
    #[test]
    fn host_refuses_x86_even_without_a_feature_requirement() {
        let region = region_with_plan("nop", "nop", &[], Vec::new());
        let Err(fault) = assemble(&region, 0, buffer_layout(&region).unwrap()) else {
            panic!("published x86 code on a non-x86 host")
        };
        assert!(fault.message.contains("x86-64 compiler host"));
    }

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn ctfe_vector_assignment_skips_physical_plan_registers() {
        use jai_asm_x64::{InlineAsmPlanBinding, InlineAsmRegisterClass};
        use jai_jir::{InlineAsmBinding, InlineAsmBindingDestination};

        const SSE: u32 = 1 << 25;
        const SSE2: u32 = 1 << 26;
        let plan_bindings = [
            InlineAsmPlanBinding {
                slot: 0,
                name: "value".into(),
                class: InlineAsmRegisterClass::Vec,
                fixed_register: None,
                value_extent: Some(16),
            },
            InlineAsmPlanBinding {
                slot: 1,
                name: "pointer".into(),
                class: InlineAsmRegisterClass::Gpr,
                fixed_register: None,
                value_extent: None,
            },
        ];
        let load =
            select_inline_asm_plan("movdqu.x", &["xmm0", "[pointer]"], &plan_bindings).unwrap();
        let xor = select_inline_asm_plan("pxor.x", &["value", "xmm0"], &plan_bindings).unwrap();
        let body = "movdqu.x xmm0, [pointer]; pxor.x value, xmm0;";
        let region = InlineAsmRegion {
            body_range: TextRange::new(0, body.len()),
            feature_range: None,
            body: body.into(),
            bindings: vec![
                InlineAsmBinding {
                    name: "value".into(),
                    class: InlineAsmRegisterClass::Vec,
                    fixed_register: None,
                    value_extent: Some(16),
                    storage_extent: None,
                    source_value: None,
                    destination: InlineAsmBindingDestination::None,
                    range: TextRange::new(0, 0),
                },
                InlineAsmBinding {
                    name: "pointer".into(),
                    class: InlineAsmRegisterClass::Gpr,
                    fixed_register: None,
                    value_extent: None,
                    storage_extent: None,
                    source_value: None,
                    destination: InlineAsmBindingDestination::None,
                    range: TextRange::new(0, 0),
                },
            ],
            pins: Vec::new(),
            declared_features: Vec::new(),
            statements: vec![
                statement_with_plan(body, load),
                statement_with_plan(body, xor),
            ],
        };
        let layout = buffer_layout(&region).unwrap();
        let host = X86HostCapabilities {
            leaf1_edx: SSE | SSE2,
            ..X86HostCapabilities::default()
        };
        let (site, bindings) = assemble_with_host_capabilities(&region, 0, layout, host).unwrap();
        let mut buffer = vec![0; site.bytes as usize];
        let source: [u8; 16] = [
            0x13, 0x27, 0x31, 0x45, 0x59, 0x63, 0x77, 0x8B, 0x9D, 0xA1, 0xB5, 0xC9, 0xDB, 0xED,
            0xF1, 0x05,
        ];
        buffer[bindings[1].offset as usize..bindings[1].offset as usize + 8]
            .copy_from_slice(&(source.as_ptr() as u64).to_ne_bytes());

        // SAFETY: the full transfer buffer and its 16-byte source remain live,
        // with no conflicting access until this synchronous region returns.
        unsafe {
            site.run(
                buffer.as_mut_ptr() as u64,
                &jai_ffi::NativeEnvironment::ordinary(),
            )
            .unwrap();
        }

        assert_eq!(
            &buffer[bindings[0].offset as usize..bindings[0].offset as usize + 16],
            &source
        );
    }

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn ctfe_vector_assignment_reserves_later_fixed_registers() {
        use jai_jir::{InlineAsmBinding, InlineAsmBindingDestination};

        let body = "nop;";
        let region = InlineAsmRegion {
            body_range: TextRange::new(0, body.len()),
            feature_range: None,
            body: body.into(),
            bindings: vec![
                InlineAsmBinding {
                    name: "free".into(),
                    class: InlineAsmRegisterClass::Vec,
                    fixed_register: None,
                    value_extent: None,
                    storage_extent: None,
                    source_value: None,
                    destination: InlineAsmBindingDestination::None,
                    range: TextRange::new(0, 0),
                },
                InlineAsmBinding {
                    name: "pinned".into(),
                    class: InlineAsmRegisterClass::Vec,
                    fixed_register: Some(InlineAsmFixedRegister::Vec(0)),
                    value_extent: None,
                    storage_extent: None,
                    source_value: None,
                    destination: InlineAsmBindingDestination::None,
                    range: TextRange::new(0, 0),
                },
            ],
            pins: Vec::new(),
            declared_features: Vec::new(),
            statements: vec![statement_with_plan(
                body,
                select_inline_asm_plan("nop", &[], &[]).unwrap(),
            )],
        };

        let layout = buffer_layout(&region).unwrap();
        assert!(
            assemble_with_host_capabilities(&region, 0, layout, X86HostCapabilities::default(),)
                .is_ok()
        );
    }

    #[test]
    fn ctfe_gather_preserves_masked_lanes_clears_masks_and_keeps_upper_indices() {
        use jai_asm_x64::{
            InlineAsmPlanBinding, InlineAsmPlanContext, InlineAsmRegisterClass,
            InlineAsmVectorWidth, select_inline_asm_plan_with_context,
        };
        use jai_jir::{InlineAsmBinding, InlineAsmBindingDestination};

        let plan_bindings = [
            InlineAsmPlanBinding {
                slot: 0,
                name: "vindex".into(),
                class: InlineAsmRegisterClass::Vec,
                fixed_register: None,
                value_extent: None,
            },
            InlineAsmPlanBinding {
                slot: 1,
                name: "gather_mask".into(),
                class: InlineAsmRegisterClass::Vec,
                fixed_register: None,
                value_extent: None,
            },
            InlineAsmPlanBinding {
                slot: 2,
                name: "gather_destination".into(),
                class: InlineAsmRegisterClass::Vec,
                fixed_register: None,
                value_extent: None,
            },
            InlineAsmPlanBinding {
                slot: 3,
                name: "index_pointer".into(),
                class: InlineAsmRegisterClass::Gpr,
                fixed_register: None,
                value_extent: None,
            },
            InlineAsmPlanBinding {
                slot: 4,
                name: "mask_pointer".into(),
                class: InlineAsmRegisterClass::Gpr,
                fixed_register: None,
                value_extent: None,
            },
            InlineAsmPlanBinding {
                slot: 5,
                name: "destination_pointer".into(),
                class: InlineAsmRegisterClass::Gpr,
                fixed_register: None,
                value_extent: None,
            },
            InlineAsmPlanBinding {
                slot: 6,
                name: "source_pointer".into(),
                class: InlineAsmRegisterClass::Gpr,
                fixed_register: None,
                value_extent: None,
            },
        ];
        let context = InlineAsmPlanContext {
            declared_vector_default: Some(InlineAsmVectorWidth::Ymm256),
        };
        let plan = |mnemonic: &str, operands: &[&str]| {
            select_inline_asm_plan_with_context(context, mnemonic, operands, &plan_bindings)
                .unwrap()
        };
        let plans = [
            plan("movdqu.x", &["vindex", "[index_pointer]"]),
            plan("movdqu.y", &["gather_mask", "[mask_pointer]"]),
            plan("movdqu.y", &["gather_destination", "[destination_pointer]"]),
            plan("gatherdps", &[
                "gather_destination",
                "[source_pointer + vindex*4]",
                "gather_mask",
            ]),
            plan("movdqu.y", &["[destination_pointer]", "gather_destination"]),
            plan("movdqu.y", &["[mask_pointer]", "gather_mask"]),
            plan("movdqu.y", &["[index_pointer]", "vindex"]),
        ];
        assert_eq!(
            plans[3]
                .effects()
                .bindings
                .iter()
                .map(|effect| effect.width_bytes)
                .collect::<Vec<_>>(),
            [32, 32, 32, 8]
        );

        let body = "gather region";
        let region = InlineAsmRegion {
            body_range: TextRange::new(0, body.len()),
            feature_range: None,
            body: body.into(),
            bindings: [
                ("vindex", InlineAsmRegisterClass::Vec, Some(32)),
                ("gather_mask", InlineAsmRegisterClass::Vec, Some(32)),
                ("gather_destination", InlineAsmRegisterClass::Vec, Some(32)),
                ("index_pointer", InlineAsmRegisterClass::Gpr, None),
                ("mask_pointer", InlineAsmRegisterClass::Gpr, None),
                ("destination_pointer", InlineAsmRegisterClass::Gpr, None),
                ("source_pointer", InlineAsmRegisterClass::Gpr, None),
            ]
            .into_iter()
            .map(|(name, class, storage_extent)| InlineAsmBinding {
                name: name.into(),
                class,
                fixed_register: None,
                value_extent: None,
                storage_extent,
                source_value: None,
                destination: InlineAsmBindingDestination::None,
                range: TextRange::new(0, 0),
            })
            .collect(),
            pins: Vec::new(),
            declared_features: vec![InlineAsmFeature::Avx, InlineAsmFeature::Avx2],
            statements: plans
                .into_iter()
                .map(|plan| statement_with_plan(body, plan))
                .collect(),
        };
        let layout = buffer_layout(&region).unwrap();
        let buffer_bytes = layout.bytes as usize;
        let host = X86HostCapabilities::current();
        if let Some(missing) = region
            .required_features()
            .into_iter()
            .find(|feature| !host.supports(*feature))
        {
            let Err(fault) = assemble_with_host_capabilities(&region, 0, layout, host) else {
                panic!("VM gather must reject missing {missing:?}");
            };
            assert!(fault.message.contains(&format!("{missing:?}")));
            return;
        }
        let (site, places) = assemble_with_host_capabilities(&region, 0, layout, host).unwrap();
        let mut buffer = vec![0; buffer_bytes];
        let source = [11u32, 22, 33, 44, 55, 66, 77, 88];
        let mut indices = [0u32, 2, 0, 0, 99, 98, 97, 96];
        let mut masks = [
            0x8000_0000u32,
            0,
            0x8000_0000,
            0,
            0x8000_0000,
            0,
            0x8000_0000,
            0,
        ];
        let mut destination = [100u32, 101, 102, 103, 104, 105, 106, 107];
        for (slot, pointer) in [
            indices.as_mut_ptr() as u64,
            masks.as_mut_ptr() as u64,
            destination.as_mut_ptr() as u64,
            source.as_ptr() as u64,
        ]
        .into_iter()
        .enumerate()
        {
            let place = &places[slot + 3];
            buffer[place.offset as usize..place.offset as usize + 8]
                .copy_from_slice(&pointer.to_ne_bytes());
        }

        // SAFETY: the transfer buffer and all four backing arrays remain live
        // and exclusively accessed by the region until it returns.
        unsafe {
            site.run(
                buffer.as_mut_ptr() as u64,
                &jai_ffi::NativeEnvironment::ordinary(),
            )
            .unwrap();
        }

        assert_eq!(destination, [11, 101, 11, 103, 11, 105, 11, 107]);
        assert_eq!(masks, [0; 8]);
        assert_eq!(indices, [0, 2, 0, 0, 0, 0, 0, 0]);
    }

    #[test]
    fn avx_admission_requires_cpu_support_and_both_xcr0_vector_states() {
        const XSAVE: u32 = 1 << 26;
        const OSXSAVE: u32 = 1 << 27;
        const AVX: u32 = 1 << 28;
        const XMM_STATE: u64 = 1 << 1;
        const YMM_STATE: u64 = 1 << 2;
        let cpu = X86HostCapabilities {
            leaf1_ecx: XSAVE | OSXSAVE | AVX,
            ..X86HostCapabilities::default()
        };
        for xcr0 in [XMM_STATE, YMM_STATE] {
            let host = X86HostCapabilities { xcr0, ..cpu };
            assert!(!host.supports(InlineAsmFeature::Avx));
            let region = region_with_plan(
                "addps.y ymm0, ymm1",
                "addps.y",
                &["ymm0", "ymm1"],
                Vec::new(),
            );
            rejects_host_admission(&region, host, "Avx");
        }
        let usable = X86HostCapabilities {
            xcr0: XMM_STATE | YMM_STATE,
            ..cpu
        };
        assert!(usable.supports(InlineAsmFeature::Avx));
    }

    #[test]
    fn selected_vex_broadcast_and_pinsrb_require_their_exact_cpu_features() {
        const SSE: u32 = 1 << 25;
        const SSSE3: u32 = 1 << 9;
        const AVX: u32 = 1 << 28;
        const XSAVE: u32 = 1 << 26;
        const OSXSAVE: u32 = 1 << 27;
        const AVX2: u32 = 1 << 5;
        let avx_host = X86HostCapabilities {
            leaf1_ecx: AVX | XSAVE | OSXSAVE,
            leaf1_edx: SSE,
            xcr0: 0x6,
            ..X86HostCapabilities::default()
        };

        let vex_add = region_with_plan(
            "addps.x xmm0, xmm1, xmm2",
            "addps.x",
            &["xmm0", "xmm1", "xmm2"],
            Vec::new(),
        );
        assert!(vex_add.required_features().contains(&InlineAsmFeature::Avx));
        let sse_only = X86HostCapabilities {
            leaf1_ecx: XSAVE | OSXSAVE,
            ..avx_host
        };
        rejects_host_admission(&vex_add, sse_only, "Avx");

        let broadcast = region_with_plan(
            "broadcastss.x xmm0, xmm1",
            "broadcastss.x",
            &["xmm0", "xmm1"],
            Vec::new(),
        );
        assert!(
            broadcast
                .required_features()
                .contains(&InlineAsmFeature::Avx2)
        );
        rejects_host_admission(&broadcast, avx_host, "Avx2");
        let avx2_host = X86HostCapabilities {
            leaf7_ebx: AVX2,
            ..avx_host
        };
        assert!(avx2_host.supports(InlineAsmFeature::Avx2));

        let pinsrb = region_with_plan(
            "pinsrb xmm0, eax, 0",
            "pinsrb",
            &["xmm0", "eax", "0"],
            Vec::new(),
        );
        let ssse3_only = X86HostCapabilities {
            leaf1_ecx: SSSE3,
            ..X86HostCapabilities::default()
        };
        assert!(
            pinsrb
                .required_features()
                .contains(&InlineAsmFeature::Sse4_1)
        );
        rejects_host_admission(&pinsrb, ssse3_only, "Sse4_1");
    }

    #[test]
    fn unsupported_host_requirements_fail_closed() {
        let requirement = InlineAsmFeature::Unsupported(jai_asm_x64::InlineAsmCpuidFeature::RDPID);
        assert!(!X86HostCapabilities::default().supports(requirement));
        let region = region_with_plan("nop", "nop", &[], vec![requirement]);
        rejects_host_admission(
            &region,
            X86HostCapabilities::default(),
            "Unsupported(RDPID)",
        );
    }

    #[test]
    fn selected_cpu_feature_plans_are_admitted_before_code_publication() {
        for (operation, body, operands, feature) in [
            (
                "lzcnt.q",
                "lzcnt.q rax, rbx",
                &["rax", "rbx"][..],
                InlineAsmFeature::Lzcnt,
            ),
            (
                "popcnt.q",
                "popcnt.q rax, rbx",
                &["rax", "rbx"][..],
                InlineAsmFeature::Popcnt,
            ),
            (
                "serialize",
                "serialize",
                &[][..],
                InlineAsmFeature::Serialize,
            ),
        ] {
            let region = region_with_plan(body, operation, operands, Vec::new());
            assert_eq!(region.required_features(), [feature]);
            let layout = buffer_layout(&region).unwrap();
            let Err(fault) =
                assemble_with_host_capabilities(&region, 0, layout, X86HostCapabilities::default())
            else {
                panic!("{operation} must reject when its CPU feature is absent");
            };

            assert!(
                fault.message.contains(&format!("{feature:?}")),
                "{}",
                fault.message
            );
        }
    }

    #[test]
    fn ctfe_refusal_precedes_host_feature_admission() {
        let region = region_with_plan("rdrand rax", "rdrand", &["rax"], vec![
            InlineAsmFeature::Rdrand,
        ]);
        let layout = buffer_layout(&region).unwrap();
        let Err(fault) =
            assemble_with_host_capabilities(&region, 0, layout, X86HostCapabilities::default())
        else {
            panic!("CTFE must refuse RDRAND");
        };

        assert!(
            fault.message.contains("nondeterministic"),
            "{}",
            fault.message
        );
    }

    #[test]
    fn ctfe_refuses_fsgsbase_state_access_even_when_the_host_allows_it() {
        let host = X86HostCapabilities {
            leaf7_ebx: 1,
            fsgsbase_os_enabled: true,
            ..X86HostCapabilities::default()
        };
        assert!(host.supports(InlineAsmFeature::Fsgsbase));

        for operation in ["rdfsbase", "rdgsbase", "wrfsbase", "wrgsbase"] {
            let body = format!("{operation} rax");
            let region = region_with_plan(&body, operation, &["rax"], Vec::new());
            let layout = buffer_layout(&region).unwrap();
            let Err(fault) = assemble_with_host_capabilities(&region, 0, layout, host) else {
                panic!("compile-time {operation} must not access thread segment state");
            };
            let expected = if operation.starts_with("rd") {
                "reads the compiling thread"
            } else {
                "change the compiler thread"
            };
            assert!(
                fault.message.contains(expected),
                "{operation}: {}",
                fault.message
            );
        }
    }

    #[test]
    fn xsave_admission_requires_os_state_support() {
        const XSAVE: u32 = 1 << 26;
        const OSXSAVE: u32 = 1 << 27;

        assert!(!xsave_is_enabled(XSAVE));
        assert!(xsave_is_enabled(XSAVE | OSXSAVE));
    }

    #[test]
    fn system_feature_admission_uses_each_instruction_cpuid_bit() {
        assert!(tsc_is_enabled(1 << 4));
        assert!(!tsc_is_enabled(1 << 27));

        assert!(rdtscp_is_enabled(1 << 27));
        assert!(!rdtscp_is_enabled(1 << 4));

        assert!(serialize_is_enabled(1 << 14));
        assert!(!serialize_is_enabled(1 << 13));
    }

    #[test]
    fn ctfe_still_refuses_nondeterministic_selected_operations() {
        let region = region_with_plan("rdrand rax", "rdrand", &["rax"], Vec::new());

        let Err(fault) = body(&region, &[]) else {
            panic!("CTFE must not execute RDRAND");
        };
        assert!(fault.message.contains("nondeterministic"));
    }

    #[test]
    fn ctfe_refuses_a_privileged_selected_plan() {
        let region = region_with_plan("hlt", "hlt", &[], Vec::new());

        let Err(fault) = body(&region, &[]) else {
            panic!("CTFE must not execute HLT");
        };
        assert!(fault.message.contains("kernel privilege"));
    }
}
