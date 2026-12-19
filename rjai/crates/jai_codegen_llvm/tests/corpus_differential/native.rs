//! LLVM half: startup assembly, object/link/execute stages, and stdout decoding.

use std::collections::BTreeMap;
use std::fs;
#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;
use std::process::Command;

use jai_codegen_llvm::LlvmToolchain;

use super::observation::{
    BackendFaultKind, Candidate, DiffResult, FaultDetails, NativeFaultKind, NativeReturn, VmOutcome,
};
use super::synthesis::{BACKING_SLAB, RegionPlan, ScalarKind, SynthArg, scalar_width};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum NativeStage {
    Codegen,
    ObjectCompile,
    Startup,
    Link,
    Execute,
    Decode,
}

impl NativeStage {
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::Codegen => "codegen",
            Self::ObjectCompile => "object_compile",
            Self::Startup => "startup",
            Self::Link => "link",
            Self::Execute => "execute",
            Self::Decode => "decode",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct NativeStageExclusion {
    pub(super) stage: NativeStage,
    pub(super) reason: String,
}

impl NativeStageExclusion {
    pub(super) fn new(stage: NativeStage, reason: impl Into<String>) -> Self {
        Self {
            stage,
            reason: reason.into(),
        }
    }
}

pub(super) fn record_stage_exclusion(
    counts: &mut BTreeMap<NativeStage, usize>,
    exclusion: &NativeStageExclusion,
) {
    *counts.entry(exclusion.stage).or_default() += 1;
}

pub(super) fn stage_count(counts: &BTreeMap<NativeStage, usize>, stage: NativeStage) -> usize {
    counts.get(&stage).copied().unwrap_or(0)
}

// The startup assembly uses the x86-64 SysV ABI and Linux syscalls.
pub(super) const SUPPORTED_HOST: bool = cfg!(all(target_os = "linux", target_arch = "x86_64"));

fn sysv_integer_reg(index: u8) -> &'static str {
    match index {
        0 => "%rdi",
        1 => "%rsi",
        2 => "%rdx",
        3 => "%rcx",
        4 => "%r8",
        5 => "%r9",
        _ => unreachable!("integer register index out of range"),
    }
}

fn emit_data_bytes(source: &mut String, bytes: &[u8]) {
    if bytes.is_empty() {
        source.push_str("  .byte 0\n");
        return;
    }
    for chunk in bytes.chunks(16) {
        source.push_str("  .byte ");
        let parts = chunk
            .iter()
            .map(|b| format!("0x{b:02x}"))
            .collect::<Vec<_>>()
            .join(", ");
        source.push_str(&parts);
        source.push('\n');
    }
}

fn emit_write_syscall(source: &mut String, addr_reg: &str, len: usize) {
    // write(1, addr, len) — addr in addr_reg, clobbers rax/rdi/rsi/rdx
    source.push_str(&format!("  mov ${len}, %edx\n"));
    source.push_str(&format!("  mov {addr_reg}, %rsi\n"));
    source.push_str("  mov $1, %edi\n");
    source.push_str("  mov $1, %eax\n");
    source.push_str("  syscall\n");
}

fn startup_source(
    entry: &str,
    return_kind: &NativeReturn,
    arguments: &[SynthArg],
    regions: &[RegionPlan],
) -> String {
    let mut source = String::new();
    source.push_str(".data\n");
    for (index, region) in regions.iter().enumerate() {
        source.push_str(&format!(".align 8\nbacking_{index}:\n"));
        emit_data_bytes(&mut source, &region.initial);
    }
    // Scratch for scalar return dump.
    source.push_str(".align 8\nreturn_buf:\n  .quad 0\n");
    source.push_str(".text\n.globl _start\n_start:\n");
    let mut integer_regs = 0u8;
    let mut sse_regs = 0u8;
    for arg in arguments {
        match arg {
            SynthArg::Scalar(scalar) => match scalar.kind {
                ScalarKind::Bool | ScalarKind::Integer { .. } => {
                    let reg = sysv_integer_reg(integer_regs);
                    integer_regs += 1;
                    source.push_str(&format!(
                        "  movabs $0x{:x}, %rax\n  mov %rax, {reg}\n",
                        scalar.bits
                    ));
                },
                ScalarKind::Float { width: 4 } => {
                    source.push_str(&format!(
                        "  mov $0x{:x}, %eax\n  movd %eax, %xmm{sse_regs}\n",
                        scalar.bits as u32
                    ));
                    sse_regs += 1;
                },
                ScalarKind::Float { width: 8 } => {
                    source.push_str(&format!(
                        "  movabs $0x{:x}, %rax\n  movq %rax, %xmm{sse_regs}\n",
                        scalar.bits
                    ));
                    sse_regs += 1;
                },
                ScalarKind::Float { .. } => unreachable!(),
            },
            SynthArg::Pointer { region } => {
                let reg = sysv_integer_reg(integer_regs);
                integer_regs += 1;
                source.push_str(&format!("  lea backing_{region}(%rip), {reg}\n"));
            },
            SynthArg::String { region, count } | SynthArg::ArrayView { region, count, .. } => {
                let data_reg = sysv_integer_reg(integer_regs);
                integer_regs += 1;
                let count_reg = sysv_integer_reg(integer_regs);
                integer_regs += 1;
                source.push_str(&format!("  lea backing_{region}(%rip), {data_reg}\n"));
                source.push_str(&format!("  movabs ${count}, {count_reg}\n"));
            },
        }
    }
    source.push_str(&format!("  call {entry}\n"));
    // Preserve return value across dump syscalls: stash in return_buf / r12/r13/r14.
    source.push_str("  mov %rax, %r12\n");
    source.push_str("  mov %rdx, %r14\n");
    source.push_str("  movq %xmm0, %r13\n");
    match return_kind {
        NativeReturn::Void => {},
        NativeReturn::Scalar(ScalarKind::Bool) => {
            source.push_str("  mov %r12b, return_buf(%rip)\n");
            source.push_str("  lea return_buf(%rip), %rsi\n");
            emit_write_syscall(&mut source, "%rsi", 1);
        },
        NativeReturn::Scalar(ScalarKind::Integer { width, .. }) => {
            match width {
                1 => source.push_str("  mov %r12b, return_buf(%rip)\n"),
                2 => source.push_str("  mov %r12w, return_buf(%rip)\n"),
                4 => source.push_str("  mov %r12d, return_buf(%rip)\n"),
                8 => source.push_str("  mov %r12, return_buf(%rip)\n"),
                _ => unreachable!(),
            }
            source.push_str("  lea return_buf(%rip), %rsi\n");
            emit_write_syscall(&mut source, "%rsi", *width);
        },
        NativeReturn::Scalar(ScalarKind::Float { width: 4 }) => {
            source.push_str("  mov %r13d, return_buf(%rip)\n");
            source.push_str("  lea return_buf(%rip), %rsi\n");
            emit_write_syscall(&mut source, "%rsi", 4);
        },
        NativeReturn::Scalar(ScalarKind::Float { width: 8 }) => {
            source.push_str("  mov %r13, return_buf(%rip)\n");
            source.push_str("  lea return_buf(%rip), %rsi\n");
            emit_write_syscall(&mut source, "%rsi", 8);
        },
        NativeReturn::Scalar(ScalarKind::Float { .. }) => unreachable!(),
        NativeReturn::String => {
            // SysV: {ptr, i64} returns in RAX (data) + RDX (count).
            // Dump little-endian count, then min(count, BACKING_SLAB) content bytes.
            source.push_str("  mov %r14, return_buf(%rip)\n");
            source.push_str("  lea return_buf(%rip), %rsi\n");
            emit_write_syscall(&mut source, "%rsi", 8);
            // Cap dump length in r14.
            source.push_str(&format!("  mov ${BACKING_SLAB}, %rax\n"));
            source.push_str("  cmp %rax, %r14\n");
            source.push_str("  cmova %rax, %r14\n");
            // write(1, data, capped_count) — if data is wild this faults → Fault outcome.
            source.push_str("  mov %r14, %rdx\n");
            source.push_str("  mov %r12, %rsi\n");
            source.push_str("  mov $1, %edi\n");
            source.push_str("  mov $1, %eax\n");
            source.push_str("  syscall\n");
        },
    }
    for (index, region) in regions.iter().enumerate() {
        source.push_str(&format!("  lea backing_{index}(%rip), %rsi\n"));
        emit_write_syscall(&mut source, "%rsi", region.initial.len());
    }
    source.push_str("  mov $60, %eax\n  xor %edi, %edi\n  syscall\n");
    source
}

pub(super) fn native_diff_result(
    candidate: &Candidate,
    return_kind: &NativeReturn,
    target: &jai_semantic_model::FrozenTarget,
) -> Result<DiffResult, NativeStageExclusion> {
    let clang = jai_test_support::require_llvm_tool("clang");
    let ld_lld = jai_test_support::require_llvm_tool("ld.lld");
    let root = jai_test_support::TestRoot::new(&format!("corpus-differential-{}", candidate.index));
    let object = root.join("program.o");
    let startup = root.join("program.s");
    let startup_object = root.join("program-start.o");
    let executable = root.join("program");

    let program = candidate
        .program
        .as_ref()
        .expect("admitted candidate retains its certified product");
    let image = program.image();
    let mut emitter = jai_codegen_llvm::LlvmModuleEmitter::new_with_aggregates(
        image.types(),
        image.constants(),
        image.aggregates(),
        target,
    );
    let (bytes, _) = LlvmToolchain::default()
        .compile_certified_program_with_debug(
            &mut emitter,
            program,
            &Default::default(),
            jai_codegen_llvm::NativeModuleOutput {
                format: jai_codegen_llvm::LlvmOutputFormat::Object,
                dumps: &[],
                native_support: None,
            },
            None,
        )
        .map_err(|error| {
            NativeStageExclusion::new(
                NativeStage::Codegen,
                format!("certified LLVM object generation: {error:?}"),
            )
        })?;
    fs::write(&object, bytes).map_err(|error| {
        NativeStageExclusion::new(NativeStage::ObjectCompile, error.to_string())
    })?;
    fs::write(
        &startup,
        startup_source(
            &candidate.name,
            return_kind,
            &candidate.arguments,
            &candidate.regions,
        ),
    )
    .map_err(|error| NativeStageExclusion::new(NativeStage::Startup, error.to_string()))?;
    let status = Command::new(&clang)
        .args(["-c"])
        .arg(&startup)
        .arg("-o")
        .arg(&startup_object)
        .status()
        .map_err(|error| NativeStageExclusion::new(NativeStage::Startup, error.to_string()))?;
    if !status.success() {
        return Err(NativeStageExclusion::new(
            NativeStage::Startup,
            "startup assembly compilation failed",
        ));
    }
    let mut plan = jai_link::LinkPlan::new(
        jai_link::OutputKind::Executable,
        &executable,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push(object.clone());
    let mut startup_plan = jai_link::StartupPlan::new("_start");
    startup_plan.objects.push(startup_object.clone());
    plan.startup = Some(startup_plan);
    jai_link::LldLinker::new(&ld_lld)
        .link(&plan)
        .map_err(|error| {
            NativeStageExclusion::new(NativeStage::Link, format!("linking: {error:?}"))
        })?;
    let output = Command::new("timeout")
        .arg("2")
        .arg(&executable)
        .output()
        .map_err(|error| {
            NativeStageExclusion::new(
                NativeStage::Execute,
                format!("running GNU timeout: {error}"),
            )
        })?;
    if output.status.code() == Some(124) {
        return Ok(DiffResult {
            outcome: VmOutcome::Timeout,
            storage: Vec::new(),
            fault: Some(FaultDetails {
                kind: BackendFaultKind::Native(NativeFaultKind::Timeout),
                message: "native entry or its initializer exceeded the two-second timeout".into(),
            }),
        });
    }
    if !output.status.success() {
        #[cfg(unix)]
        let signal = output.status.signal();
        #[cfg(not(unix))]
        let signal = None;
        let (kind, message) = if let Some(code) = output.status.code() {
            (
                NativeFaultKind::Exit(code),
                format!("native process exited with status {code}"),
            )
        } else if let Some(signal) = signal {
            (
                NativeFaultKind::Signal(signal),
                format!("native process terminated by signal {signal}"),
            )
        } else {
            (
                NativeFaultKind::UnknownStatus,
                "native process failed without an exit code or signal".into(),
            )
        };
        return Ok(DiffResult {
            outcome: VmOutcome::Fault,
            storage: Vec::new(),
            fault: Some(FaultDetails {
                kind: BackendFaultKind::Native(kind),
                message,
            }),
        });
    }
    let stdout = output.stdout;
    let mut offset = 0usize;
    let outcome = match return_kind {
        NativeReturn::Void => VmOutcome::Normal,
        NativeReturn::Scalar(kind) => {
            let width = scalar_width(*kind);
            if stdout.len() < offset + width {
                return Err(NativeStageExclusion::new(
                    NativeStage::Decode,
                    format!(
                        "native stdout too short for return: got {} need {width}",
                        stdout.len()
                    ),
                ));
            }
            let bytes = stdout[offset..offset + width].to_vec();
            offset += width;
            VmOutcome::Value(bytes)
        },
        NativeReturn::String => {
            if stdout.len() < offset + 8 {
                return Err(NativeStageExclusion::new(
                    NativeStage::Decode,
                    format!(
                        "native stdout too short for string count: got {}",
                        stdout.len()
                    ),
                ));
            }
            let count = u64::from_le_bytes(stdout[offset..offset + 8].try_into().unwrap());
            offset += 8;
            let take = (count as usize).min(BACKING_SLAB);
            if stdout.len() < offset + take {
                return Err(NativeStageExclusion::new(
                    NativeStage::Decode,
                    format!(
                        "native stdout too short for string content: got {} need {}",
                        stdout.len(),
                        offset + take
                    ),
                ));
            }
            let mut bytes = Vec::with_capacity(8 + take);
            bytes.extend_from_slice(&count.to_le_bytes());
            bytes.extend_from_slice(&stdout[offset..offset + take]);
            offset += take;
            VmOutcome::Value(bytes)
        },
    };
    let mut storage = Vec::with_capacity(candidate.regions.len());
    for region in &candidate.regions {
        let len = region.initial.len();
        if stdout.len() < offset + len {
            return Err(NativeStageExclusion::new(
                NativeStage::Decode,
                format!(
                    "native stdout too short for region: got {} need {} at offset {offset}",
                    stdout.len(),
                    offset + len
                ),
            ));
        }
        storage.push(stdout[offset..offset + len].to_vec());
        offset += len;
    }
    Ok(DiffResult {
        outcome,
        storage,
        fault: None,
    })
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn run_startup_alignment_fixture(name: &str, entry: &str) -> std::process::ExitStatus {
    let clang = jai_test_support::require_llvm_tool("clang");
    let ld_lld = jai_test_support::require_llvm_tool("ld.lld");
    let root = jai_test_support::TestRoot::new(name);
    let startup = root.join("startup.s");
    let startup_object = root.join("startup.o");
    let callees = root.join("callees.s");
    let callees_object = root.join("callees.o");
    let executable = root.join("probe");
    let entry_symbol = "sampled_entry";

    fs::write(
        &startup,
        startup_source(entry_symbol, &NativeReturn::Void, &[], &[]),
    )
    .unwrap();
    fs::write(
        &callees,
        format!(".text\n.globl {entry_symbol}\n{entry_symbol}:\n{entry}\n"),
    )
    .unwrap();
    for (source, object) in [(&startup, &startup_object), (&callees, &callees_object)] {
        assert!(
            Command::new(&clang)
                .args(["-c"])
                .arg(source)
                .arg("-o")
                .arg(object)
                .status()
                .unwrap()
                .success(),
            "assembly compilation failed for {}",
            source.display()
        );
    }
    let mut plan = jai_link::LinkPlan::new(
        jai_link::OutputKind::Executable,
        &executable,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push(callees_object);
    let mut startup_plan = jai_link::StartupPlan::new("_start");
    startup_plan.objects.push(startup_object);
    plan.startup = Some(startup_plan);
    jai_link::LldLinker::new(&ld_lld).link(&plan).unwrap();
    Command::new(executable.to_str().unwrap()).status().unwrap()
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
const ASSERT_SYSV_ENTRY_ALIGNMENT: &str =
    "  mov %rsp, %rax\n  and $15, %rax\n  cmp $8, %rax\n  jne 1f\n  ret\n1:\n  ud2";

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn startup_calls_sampled_entry_with_sysv_stack_alignment() {
    let status = run_startup_alignment_fixture(
        "corpus-differential-entry-stack-alignment",
        ASSERT_SYSV_ENTRY_ALIGNMENT,
    );
    assert!(
        status.success(),
        "the sampled entry observed a misaligned SysV stack: {status:?}"
    );
}

#[test]
fn native_stage_exclusions_are_counted_separately_from_observations() {
    let stages = [
        NativeStage::Codegen,
        NativeStage::ObjectCompile,
        NativeStage::Startup,
        NativeStage::Link,
        NativeStage::Execute,
        NativeStage::Decode,
    ];
    let mut counts = BTreeMap::new();
    for stage in stages {
        record_stage_exclusion(
            &mut counts,
            &NativeStageExclusion::new(stage, "synthetic failure"),
        );
    }
    assert_eq!(counts.len(), stages.len());
    for stage in stages {
        assert_eq!(counts.get(&stage), Some(&1));
        assert!(!stage.label().is_empty());
    }
}
